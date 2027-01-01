#!/usr/bin/env bash
# Ends the action with the first failure among its commands: the plan, the
# safety report, the generation and then lint. Reads PLAN_EXIT_CODE,
# SAFETY_EXIT_CODE, GENERATE_EXIT_CODE and LINT_EXIT_CODE.
set -euo pipefail

for code in "$PLAN_EXIT_CODE" "$SAFETY_EXIT_CODE" "$GENERATE_EXIT_CODE" "$LINT_EXIT_CODE"; do
	if [[ "$code" != "0" ]]; then
		exit "$code"
	fi
done
