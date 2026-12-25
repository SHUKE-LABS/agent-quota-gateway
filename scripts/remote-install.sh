#!/usr/bin/env bash
# Installs (or upgrades) agent-quota-gateway on the local machine. Runs as
# root on the target — invoked by scripts/deploy.sh over ssh+sudo. Takes
# the uploaded binary and unit paths as args; all install destinations are
# fixed.
#
# Config model (issue #198): the living source of truth is aqg.json in the
# service StateDirectory (/var/lib/agent-quota-gateway/aqg.json), written and
# rewritten by the service itself (0600, DynamicUser-owned). The env file this
# script seeds is only a FIRST-START bootstrap: on the first start with no
# aqg.json, the gateway reads its AQG_POOL_* vars (+ any state file) to
# generate aqg.json, then never consults the environment again. This script
# never overwrites an existing env file, and never touches aqg.json.
#
# That one-time read is why a first install is enabled but NOT started (issue
# #422): starting on the unfilled template would write a zero-pool aqg.json,
# and everything the operator then put in the env file would be ignored.
#
# Legacy state-file operator intent (issue #241): on a subsequent start the
# gateway reconciles any unmigrated state-file priority_override into aqg.json,
# then removes the consumed key. Deletion is retried after a crash/write failure;
# once it succeeds, aqg.json is the single source of priority intent.
set -euo pipefail

BIN=agent-quota-gateway
SRC_BIN="${1:?usage: remote-install.sh <binary> <unit>}"
SRC_UNIT="${2:?usage: remote-install.sh <binary> <unit>}"
# Prefix for every path this script touches, so scripts/test-remote-install.sh
# can run it unprivileged. Unset in a real install. Messages print the
# unprefixed paths.
ROOT="${AQG_INSTALL_ROOT:-}"
ENV_DIR=/etc/agent-quota-gateway
ENV_FILE="${ENV_DIR}/aqg.env"
LIVE_CONFIG="/var/lib/${BIN}/aqg.json"
PORT="${AQG_PORT:-9949}"
INSTALLED_UNIT="${ROOT}/etc/systemd/system/${BIN}.service"
# Seconds to wait for a reload to finish: a little more than the 30 s after
# which the old process gives up on the new one (handoffLimit in handoff.go).
RELOAD_WAIT="${AQG_RELOAD_WAIT:-35}"

# Reload only if the service already runs on this very unit (issue #432). On
# any other unit the running binary may have no SIGHUP handler, and the signal
# would kill it. Decided here because the unit is overwritten below.
reload=0
if systemctl is-active --quiet "${BIN}.service" &&
	cmp -s "${SRC_UNIT}" "${INSTALLED_UNIT}" &&
	grep -q '^ExecReload=' "${INSTALLED_UNIT}"; then
	reload=1
fi

main_pid() { systemctl show -p MainPID --value "${BIN}.service"; }

# reload_service hands over to the new binary without cutting streams.
# `systemctl reload` returns once the signal is sent, so success is a new
# MainPID. On failure it never restarts: that would replace a working process
# with a binary that has just failed to start.
reload_service() {
	local old new i
	old="$(main_pid)"
	new="${old}"
	systemctl reload "${BIN}.service" || {
		echo ">> ERROR: 'systemctl reload ${BIN}' failed; not restarting." >&2
		return 1
	}
	for (( i = 0; i < RELOAD_WAIT; i++ )); do
		sleep 1
		new="$(main_pid)"
		# 0 means no main process, and empty that the query failed.
		if [[ "${new}" != "${old}" && "${new:-0}" != 0 ]]; then
			echo ">> reloaded: process ${new} took over from ${old}, which is finishing its open requests"
			return 0
		fi
	done
	if [[ "${new}" == "${old}" ]]; then
		echo ">> ERROR: no handoff within ${RELOAD_WAIT} s; the old version is still serving (process ${old})." >&2
		echo "   The new binary is on disk, so the next restart will start it." >&2
	else
		echo ">> ERROR: ${BIN} has no main process ${RELOAD_WAIT} s after the reload; it is not serving." >&2
	fi
	echo "   See why: journalctl -u ${BIN} -n 50" >&2
	return 1
}

# install(1) is atomic (write-temp + rename) so an in-flight request never
# sees a half-written binary; the service is reloaded or restarted after.
install -m 0755 "${SRC_BIN}" "${ROOT}/usr/local/bin/${BIN}"
install -m 0644 "${SRC_UNIT}" "${INSTALLED_UNIT}"
install -d -m 0750 "${ROOT}${ENV_DIR}"

start_now=1
if [[ ! -e "${ROOT}${ENV_FILE}" && -e "${ROOT}${LIVE_CONFIG}" ]]; then
	# An upgrade whose env file was removed after the first start, which the
	# unit file allows. Move to the new binary; a new template would only be
	# ignored.
	echo ">> ${LIVE_CONFIG} is the live config; not creating ${ENV_FILE}"
elif [[ ! -e "${ROOT}${ENV_FILE}" ]]; then
	start_now=0
	ts_ip="$(tailscale ip -4 2>/dev/null | head -n1 || true)"
	# Never write a made-up address as a live value: it would be saved to
	# aqg.json and the bind would fail on every restart.
	if [[ -n "${ts_ip}" ]]; then
		listen_line="SHARED_LISTEN_ADDR=${ts_ip}:${PORT}"
	else
		listen_line="# SHARED_LISTEN_ADDR=<this-host-ip>:${PORT}"
	fi
	umask 077
	cat >"${ROOT}${ENV_FILE}" <<ENV
# FIRST-START bootstrap seed only (issue #198). On the first start with no
# aqg.json, the gateway reads these vars to generate its config file at
# ${LIVE_CONFIG}, then never reads the environment again — edit the
# pools THERE afterwards (or via the UI). Fill in, then: sudo systemctl start ${BIN}
# SHARED_LISTEN_ADDR binds this host's Tailscale (or other overlay/LAN) IP.
# Leave it out for loopback only (127.0.0.1:8080).
${listen_line}
# AQG_POOL_AUTO_BACKEND_A=sk-ant-oat...
# AQG_POOL_AUTO_BACKEND_B=sk-ant-oat...
ENV
	chmod 0600 "${ROOT}${ENV_FILE}"
	echo ">> created ${ENV_FILE} (bootstrap seed); ${BIN} is NOT started yet"
	echo "   1. sudo nano ${ENV_FILE}   # set pools and, if wanted, SHARED_LISTEN_ADDR"
	echo "   2. sudo systemctl start ${BIN}"
	echo "   after first start the live config is ${LIVE_CONFIG} (edit there / via the UI)"
else
	echo ">> kept existing ${ENV_FILE}"
	# A common footgun: pointing the unit at a sourced shell env file.
	# systemd's EnvironmentFile is not a shell — it ignores `export `-prefixed
	# lines (logging their values to the journal) and does not expand $VAR.
	if grep -qE '^[[:space:]]*export ' "${ROOT}${ENV_FILE}" 2>/dev/null; then
		echo ">> WARNING: ${ENV_FILE} contains 'export '-prefixed lines."
		echo "   systemd will NOT parse them (and logs their values to the journal)."
		echo "   Use bare KEY=value lines with resolved values; see deploy/aqg.env.example."
	fi
fi

systemctl daemon-reload
systemctl enable "${BIN}.service" >/dev/null 2>&1 || true
if (( start_now )); then
	if (( reload )); then
		reload_service || exit 1
	else
		systemctl restart "${BIN}.service" || true
		sleep 1
	fi
	systemctl --no-pager --full --lines=0 status "${BIN}.service" || true
	# Only with an env file to re-seed from: without one, removing aqg.json
	# would just lose the pools.
	if [[ -e "${ROOT}${ENV_FILE}" ]]; then
		echo ">> if pools or the address in ${ENV_FILE} are being ignored, ${LIVE_CONFIG}"
		echo "   already existed. Add pools via the UI/API, or re-seed from ${ENV_FILE}"
		echo "   (this discards every change made through the UI/API):"
		echo "   sudo systemctl stop ${BIN} && sudo rm ${LIVE_CONFIG} && sudo systemctl start ${BIN}"
	fi
fi
echo ">> installed version: $("${ROOT}/usr/local/bin/${BIN}" -version 2>&1 || echo '?')"
