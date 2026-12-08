# shellcheck shell=bash
# bounded_run runs a command with a time limit, for gates whose subject can
# hang: a mutated installer is broken on purpose, and a guard it lost can leave
# it waiting on a transfer that never ends. Without a limit the hang ends only
# at the job timeout, which reports a cancelled job rather than the case that
# hung.
#
#   bounded_run SECONDS COMMAND [ARG...]
#
# The command's exit status is returned. When the limit passes, the command and
# every process below it are stopped and the status is 124, the status
# coreutils timeout uses, so a caller can tell a hang from a refusal. This is
# written for bash 3.2 and BSD userland, where timeout(1) does not exist.
#
# The watchdog sleeps the whole limit in the background and has no trap: the
# caller's traps are taken off while it is forked and put back at once. A forked
# shell keeps its parent's traps until it resets them, and a TERM that reached
# the watchdog in that window ran the caller's EXIT trap there. The install gate
# lost its work directory, fixture site and all, in the middle of a run, and a
# TERM the window swallowed left the watchdog asleep for the whole limit, so a
# command that had finished was reported as hung. Without a trap, a TERM ends
# the watchdog at any moment. Its sleep reads and writes nothing, so a sleep
# left behind by that TERM holds no pipe of the caller's open and ends on its
# own.
#
# A command that ignores TERM is sent KILL after a grace period. A process
# that left the tree before the limit (a daemon that forked twice) is out of
# reach, as it is for timeout(1).

# bounded_run_tree prints a process and every process below it, parents first.
bounded_run_tree() {
	local pid="$1" child
	printf '%s\n' "$pid"
	for child in $(pgrep -P "$pid" 2>/dev/null); do
		bounded_run_tree "$child"
	done
}

# bounded_run_stop sends TERM to a process and everything below it, and KILL to
# whatever of them is still running five seconds later. The tree is listed
# before the first signal, because a child whose parent dies is no longer below
# anything.
bounded_run_stop() {
	local pids p alive waited=0
	pids="$(bounded_run_tree "$1")"
	for p in $pids; do
		kill -TERM "$p" 2>/dev/null || true
	done
	while [ "$waited" -lt 5 ]; do
		alive=""
		for p in $pids; do
			if kill -0 "$p" 2>/dev/null; then
				alive="$alive $p"
			fi
		done
		[ -z "$alive" ] && return 0
		sleep 1
		waited=$((waited + 1))
	done
	for p in $pids; do
		kill -KILL "$p" 2>/dev/null || true
	done
}

# bounded_wait waits for a background job the caller already started, with the
# same limit and the same status as bounded_run. It is the half of bounded_run a
# caller needs when it must act between starting the job and waiting for it.
#
#   bounded_wait SECONDS PID
bounded_wait() {
	local limit="$1" pid="$2" marker watchdog saved status=0
	marker="$(mktemp "${TMPDIR:-/tmp}/bounded-run.XXXXXX")"
	rm -f "$marker"
	saved="$(trap -p EXIT INT TERM)"
	trap - EXIT INT TERM
	# The watchdog writes nothing a caller wants, and its stderr is often the
	# command's captured output.
	(
		# The redirections close the caller's descriptors in the sleep; they are
		# not input for it.
		# shellcheck disable=SC2217
		sleep "$limit" </dev/null >/dev/null 2>&1 || exit 0
		: >"$marker"
		# From here on the watchdog stops the tree, and the caller's TERM must
		# not cut that short: the direct child dies of the first TERM, the
		# caller's wait returns, and a descendant that ignores TERM would never
		# see the KILL.
		trap '' TERM
		bounded_run_stop "$pid"
	) 2>/dev/null &
	watchdog=$!
	eval "$saved"
	wait "$pid" 2>/dev/null || status=$?
	kill -TERM "$watchdog" 2>/dev/null || true
	wait "$watchdog" 2>/dev/null || true
	if [ -e "$marker" ]; then
		rm -f "$marker"
		return 124
	fi
	return "$status"
}

bounded_run() {
	local limit="$1"
	shift
	# <&0 keeps the caller's standard input: without a redirection of its own, a
	# command started with & reads /dev/null in a shell without job control.
	"$@" <&0 &
	bounded_wait "$limit" $!
}
