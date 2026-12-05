#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# This file has the following tasks
# a) It reads the e2e timeout from the configuration file
# b) It prints a warning if the test has reached 80% of it's execution time
# c) N minutes before the end of the execution time, it will start uploading the current output as azure artifacts

HERE="`dirname \"$0\"`"             # relative
HERE="`( cd \"$HERE\" && pwd )`"    # absolutized and normalized
if [ -z "$HERE" ] ; then
  exit 1
fi

if [ -n "${TF_BUILD+x}" ]; then
  echo "[INFO] Azure Pipelines environment detected: $0 will rely on Azure-specific environment variables."
  job_name="$AGENT_JOBNAME"
  temporary_folder="$AGENT_TEMPDIRECTORY"
  job_timeout="$SYSTEM_JOBTIMEOUT"
  pipeline_start_time="${SYSTEM_PIPELINESTARTTIME}"
elif [ -n "${GITHUB_ACTIONS+x}" ]; then
  echo "[INFO] GitHub Actions environment detected: $0 will rely on GHA-specific environment variables."
  job_name="${GITHUB_JOB}"
  temporary_folder="${RUNNER_TEMP}"

  if [ -n "${GHA_JOB_TIMEOUT+x}" ]; then
    job_timeout="${GHA_JOB_TIMEOUT}"
  else
    echo "[ERROR] GHA_JOB_TIMEOUT is not set: GHA_JOB_TIMEOUT needs to be set by the workflow because there is no pre-defined environment variable available for this parameter for now."
    exit 1
  fi

  if [ -n "${GHA_PIPELINE_START_TIME+x}" ]; then
    pipeline_start_time="${GHA_PIPELINE_START_TIME}"
  else
    echo "[ERROR] GHA_PIPELINE_START_TIME is not set: GHA_PIPELINE_START_TIME needs to be set by the workflow because there is no pre-defined environment variable available for this parameter for now."
    exit 1
  fi
else
  echo "[ERROR] No CI environment detected that could be used for injecting the parameters which are needed by $0."
  exit 1
fi

source "${HERE}/../ci/controller_utils.sh"

source ./tools/azure-pipelines/debug_files_utils.sh
prepare_debug_files "${temporary_folder}" "${job_name}"
export FLINK_LOG_DIR="$DEBUG_FILES_OUTPUT_DIR/flink-logs"
mkdir $FLINK_LOG_DIR || { echo "FAILURE: cannot create log directory '${FLINK_LOG_DIR}'." ; exit 1; }
sudo apt-get install -y moreutils

REAL_START_SECONDS=$(date +"%s")
REAL_END_SECONDS=$(date -d "${pipeline_start_time} + ${job_timeout} minutes" +"%s")
REAL_TIMEOUT_SECONDS=$(($REAL_END_SECONDS - $REAL_START_SECONDS))
KILL_SECONDS_BEFORE_TIMEOUT=$((2 * 60))

command_budget=$((REAL_TIMEOUT_SECONDS - KILL_SECONDS_BEFORE_TIMEOUT))
if (( command_budget <= 0 )); then
  echo "[ERROR] No time remains for test execution before artifact upload." >&2
  exit 124
fi
echo "Running command '$*' with a timeout of $((command_budget / 60)) minutes."

function timeout_watchdog() {
  # 95%
  sleep $(($REAL_TIMEOUT_SECONDS * 95 / 100))
  echo "=========================================================================================="
  echo "=== WARNING: This task took already 95% of the available time budget of $((REAL_TIMEOUT_SECONDS / 60)) minutes ==="
  echo "=========================================================================================="
  print_stacktraces | tee "$DEBUG_FILES_OUTPUT_DIR/jps-traces.0"
}

# Stop the diagnostics timer and its sleep even when the test returns nonzero.
set -m
(set +m; timeout_watchdog) &
WATCHDOG_PID=$!
set +m
trap 'kill -TERM -- "-$WATCHDOG_PID" 2>/dev/null; wait "$WATCHDOG_PID" 2>/dev/null || :' EXIT

# Follow the controller PID, not pipe EOF: a surviving helper may inherit its log FD.
log="$DEBUG_FILES_OUTPUT_DIR/watchdog"
: > "$log" || exit 1
timeout --kill-after=10s "${command_budget}s" "$@" > "$log" 2>&1 &
controller_pid=$!
tail --pid="$controller_pid" -n +1 -f "$log" | ts
log_status=("${PIPESTATUS[@]}")
wait "$controller_pid"
TEST_EXIT_CODE=$?
if (( TEST_EXIT_CODE == 124 )); then
  echo "[ERROR] Controller exited with timeout status 124 (budget: ${command_budget}s)." >&2
fi
if (( TEST_EXIT_CODE == 0 && (log_status[0] != 0 || log_status[1] != 0) )); then
  echo "[ERROR] Failed to stream the controller log." >&2
  TEST_EXIT_CODE=1
fi

if [[ "$TEST_EXIT_CODE" == 0 ]]; then
  echo "[INFO] Test execution finished with exit code 0. Artifacts related to the watchdog process will be cleaned up."
  rm $DEBUG_FILES_OUTPUT_DIR/watchdog
  rm -f $DEBUG_FILES_OUTPUT_DIR/jps-traces.*

  unset_debug_artifacts_if_empty
fi

# properly forward exit code
exit $TEST_EXIT_CODE
