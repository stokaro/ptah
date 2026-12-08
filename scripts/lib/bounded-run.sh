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
# The watchdog sleeps the whole limit in the background. When the command ends
# first, the watchdog and its sleep are stopped, so a gate calling this dozens
# of times pays nothing for it and leaves no sleep behind.

bounded_run_kill_tree() {
	local pid="$1" child
	for child in $(pgrep -P "$pid" 2>/dev/null); do
		bounded_run_kill_tree "$child"
	done
	kill -TERM "$pid" 2>/dev/null || true
}

# bounded_wait waits for a background job the caller already started, with the
# same limit and the same status as bounded_run. It is the half of bounded_run a
# caller needs when it must act between starting the job and waiting for it.
#
#   bounded_wait SECONDS PID
bounded_wait() {
	local limit="$1" pid="$2" marker watchdog status=0
	marker="$(mktemp "${TMPDIR:-/tmp}/bounded-run.XXXXXX")"
	rm -f "$marker"
	# The trap is set before the sleep starts and names the sleep through the
	# subshell's own job table, so a stop that arrives at any moment, even
	# between starting the sleep and recording its pid, takes the sleep with it.
	(
		trap 'kill $(jobs -p) 2>/dev/null; exit 0' TERM
		sleep "$limit" &
		wait $! || exit 0
		: >"$marker"
		bounded_run_kill_tree "$pid"
	) &
	watchdog=$!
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
