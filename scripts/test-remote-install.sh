#!/usr/bin/env bash
# Test driver for scripts/remote-install.sh: runs the real installer against a
# temporary root with systemctl, tailscale and sleep stubbed on PATH.
# Run by CI as `bash scripts/test-remote-install.sh`.
set -u

REPO="$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

UNIT="${REPO}/deploy/agent-quota-gateway.service"

failures=0
check() {
	local label="${1}"
	shift
	if "$@"; then
		printf 'ok   - %s\n' "${label}"
	else
		printf 'FAIL - %s\n' "${label}"
		failures=$((failures + 1))
	fi
}
has() { grep -qE -- "${2}" "${1}"; }
lacks() { [[ -f "${1}" ]] && ! grep -qE -- "${2}" "${1}"; }

mkdir "${TMP}/stubs"
cat >"${TMP}/stubs/systemctl" <<'STUB'
#!/usr/bin/env bash
# FAKE_INACTIVE=1: the service is not running. FAKE_RELOAD: what MainPID does
# after a reload: "ok" (default) changes on the third query, "stuck" never
# changes, "dead" becomes 0, "refused" makes the reload itself fail.
printf '%s\n' "$*" >>"${SYSTEMCTL_LOG}"
case "${1}" in
is-active) [[ -z "${FAKE_INACTIVE:-}" ]] ;;
reload) [[ "${FAKE_RELOAD:-ok}" != refused ]] ;;
show)
	queries="$(sed -n '/^reload /,$p' "${SYSTEMCTL_LOG}" | grep -c '^show ')"
	case "${FAKE_RELOAD:-ok}" in
	ok) if (( queries >= 3 )); then echo 200; else echo 100; fi ;;
	dead) if (( queries >= 1 )); then echo 0; else echo 100; fi ;;
	*) echo 100 ;;
	esac
	;;
esac
STUB
# Like the real CLI with tailscaled down: message on stderr, non-zero exit.
cat >"${TMP}/stubs/tailscale" <<'STUB'
#!/usr/bin/env bash
[[ -n "${FAKE_TS_IP:-}" ]] || { echo "no current Tailscale IPs" >&2; exit 1; }
printf '%s\n' "${FAKE_TS_IP}"
STUB
printf '#!/usr/bin/env bash\n' >"${TMP}/stubs/sleep"
printf '#!/usr/bin/env bash\necho v0.0.0-test\n' >"${TMP}/binary"
chmod +x "${TMP}/stubs/"* "${TMP}/binary"

# new_root <name>: sets root/env_file/live_config/calls/out for one scenario.
new_root() {
	root="${TMP}/${1}"
	env_file="${root}/etc/agent-quota-gateway/aqg.env"
	live_config="${root}/var/lib/agent-quota-gateway/aqg.json"
	calls="${root}/systemctl.log"
	out="${root}/out.log"
	mkdir -p "${root}/usr/local/bin" "${root}/etc/systemd/system" \
		"${env_file%/*}" "${live_config%/*}"
	: >"${calls}"
}

# upgrade_root <name>: new_root for a host that already runs the shipped unit.
upgrade_root() {
	new_root "${1}"
	installed_unit="${root}/etc/systemd/system/agent-quota-gateway.service"
	printf 'AQG_POOL_AUTO_BACKEND_A=fake\n' >"${env_file}"
	cp "${UNIT}" "${installed_unit}"
}

# run_installer [VAR=value...]: runs the installer in the current scenario.
# NEW_UNIT overrides the unit to install.
run_installer() {
	env -u AQG_PORT PATH="${TMP}/stubs:${PATH}" AQG_INSTALL_ROOT="${root}" \
		SYSTEMCTL_LOG="${calls}" "$@" \
		bash "${REPO}/scripts/remote-install.sh" "${TMP}/binary" \
		"${NEW_UNIT:-${UNIT}}" >"${out}" 2>&1
}
fails() { ! "$@"; }

STARTED='(^| )(start|restart)( |$)'
RESTARTED='^restart agent-quota-gateway'
RELOADED='^reload agent-quota-gateway'
ENABLED='^enable agent-quota-gateway'

new_root fresh-no-tailscale
check 'fresh install succeeds' run_installer
check 'fresh install enables the unit' has "${calls}" "${ENABLED}"
check 'fresh install neither starts nor restarts' lacks "${calls}" "${STARTED}"
check 'fresh install does not reload' lacks "${calls}" "${RELOADED}"
check 'fresh install does not query status' lacks "${calls}" '(^| )status( |$)'
check 'fresh install prints the edit step' has "${out}" 'nano /etc/agent-quota-gateway/aqg\.env'
check 'fresh install prints the start step' has "${out}" 'systemctl start agent-quota-gateway'
check 'fresh install never says restart' lacks "${out}" 'systemctl restart'
check 'template says start' has "${env_file}" 'systemctl start agent-quota-gateway'
check 'no Tailscale IP: no active SHARED_LISTEN_ADDR' lacks "${env_file}" '^[[:space:]]*SHARED_LISTEN_ADDR'
check 'template is 0600' test "$(stat -c %a "${env_file}")" = 600
check 'reports the installed version' has "${out}" 'installed version: v0\.0\.0-test'

new_root fresh-tailscale
check 'fresh install with Tailscale succeeds' run_installer FAKE_TS_IP=100.101.102.103
check 'Tailscale IP: active <ip>:<port>' has "${env_file}" '^SHARED_LISTEN_ADDR=100\.101\.102\.103:9949$'

new_root fresh-tailscale-port
check 'fresh install with AQG_PORT succeeds' run_installer FAKE_TS_IP=100.101.102.103 AQG_PORT=7000
check 'AQG_PORT sets the port' has "${env_file}" '^SHARED_LISTEN_ADDR=100\.101\.102\.103:7000$'

new_root upgrade
# No trailing newline, so a rewrite through the shell would show up.
printf 'SHARED_LISTEN_ADDR=100.1.2.3:9949\nAQG_POOL_AUTO_BACKEND_A=fake' >"${env_file}"
cp "${env_file}" "${root}/before"
check 'upgrade succeeds' run_installer FAKE_TS_IP=100.101.102.103
check 'upgrade enables the unit' has "${calls}" "${ENABLED}"
check 'upgrade with no installed unit restarts' has "${calls}" "${RESTARTED}"
check 'upgrade with no installed unit does not reload' lacks "${calls}" "${RELOADED}"
check 'upgrade shows status' has "${calls}" '(^| )status agent-quota-gateway'
check 'upgrade leaves the env file byte-identical' cmp -s "${root}/before" "${env_file}"
check 'upgrade prints the recovery command' has "${out}" 'rm /var/lib/agent-quota-gateway/aqg\.json'
check 'recovery warns that UI/API changes are lost' has "${out}" 'discards every change made through the UI/API'

new_root upgrade-env-removed
printf '{}' >"${live_config}"
check 'upgrade without an env file succeeds' run_installer
check 'upgrade without an env file restarts' has "${calls}" "${RESTARTED}"
check 'upgrade without an env file writes no template' test ! -e "${env_file}"
check 'upgrade without an env file does not suggest removing aqg.json' lacks "${out}" 'rm /var/lib'

upgrade_root reload
check 'reload upgrade succeeds' run_installer
check 'reload upgrade reloads' has "${calls}" "${RELOADED}"
check 'reload upgrade never restarts' lacks "${calls}" "${RESTARTED}"
check 'reload upgrade waits for the new MainPID' has "${out}" 'process 200 took over from 100'

upgrade_root reload-stuck
check 'MainPID never changes: fails' fails run_installer FAKE_RELOAD=stuck AQG_RELOAD_WAIT=3
check 'MainPID never changes: reloaded' has "${calls}" "${RELOADED}"
check 'MainPID never changes: never restarts' lacks "${calls}" "${RESTARTED}"
check 'MainPID never changes: says so' has "${out}" 'old version is still serving'

upgrade_root reload-dead
check 'no main process after reload: fails' fails run_installer FAKE_RELOAD=dead AQG_RELOAD_WAIT=3
check 'no main process after reload: never restarts' lacks "${calls}" "${RESTARTED}"
check 'no main process after reload: says so' has "${out}" 'it is not serving'
check 'no main process after reload: does not claim the old version serves' lacks "${out}" 'still serving'

upgrade_root reload-refused
check 'reload refused: fails' fails run_installer FAKE_RELOAD=refused
check 'reload refused: never restarts' lacks "${calls}" "${RESTARTED}"
check 'reload refused: says so' has "${out}" 'reload agent-quota-gateway. failed'

upgrade_root unit-differs
echo '# local edit' >>"${installed_unit}"
check 'different unit: succeeds' run_installer
check 'different unit: restarts' has "${calls}" "${RESTARTED}"
check 'different unit: never reloads' lacks "${calls}" "${RELOADED}"
check 'different unit: is replaced' cmp -s "${UNIT}" "${installed_unit}"

upgrade_root unit-without-execreload
grep -v '^ExecReload=' "${UNIT}" >"${installed_unit}"
cp "${installed_unit}" "${root}/new.service"
NEW_UNIT="${root}/new.service"
check 'identical unit without ExecReload: succeeds' run_installer
unset NEW_UNIT
check 'identical unit without ExecReload: restarts' has "${calls}" "${RESTARTED}"
check 'identical unit without ExecReload: never reloads' lacks "${calls}" "${RELOADED}"

upgrade_root inactive
check 'inactive service: succeeds' run_installer FAKE_INACTIVE=1
check 'inactive service: restarts' has "${calls}" "${RESTARTED}"
check 'inactive service: never reloads' lacks "${calls}" "${RELOADED}"

if command -v systemd-analyze >/dev/null; then
	# verify rejects an ExecStart that is not installed, so point it at a
	# program that exists.
	mkdir "${TMP}/verify"
	sed 's|^ExecStart=.*|ExecStart=/bin/true|' "${UNIT}" >"${TMP}/verify/${UNIT##*/}"
	check 'systemd-analyze verify accepts the unit' systemd-analyze verify "${TMP}/verify/${UNIT##*/}"
else
	echo 'skip - systemd-analyze is not installed'
fi

example="${REPO}/deploy/aqg.env.example"
check 'example has no active 100.64.0.0 line' lacks "${example}" '^[[:space:]]*[^#[:space:]].*100\.64\.0\.0'
check 'example has no active SHARED_LISTEN_ADDR' lacks "${example}" '^[[:space:]]*SHARED_LISTEN_ADDR'
check 'example says start' has "${example}" 'systemctl start agent-quota-gateway'

if (( failures )); then
	printf '\n%d check(s) failed; installer output:\n' "${failures}"
	tail -n +1 "${TMP}"/*/out.log
	exit 1
fi
printf '\nall installer checks passed\n'
