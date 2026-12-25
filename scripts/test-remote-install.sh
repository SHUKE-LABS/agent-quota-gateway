#!/usr/bin/env bash
# Test driver for scripts/remote-install.sh: runs the real installer against a
# temporary root with systemctl, tailscale and sleep stubbed on PATH.
# Run by CI as `bash scripts/test-remote-install.sh`.
set -u

REPO="$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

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
printf '%s\n' "$*" >>"${SYSTEMCTL_LOG}"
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

# run_installer [VAR=value...]: runs the installer in the current scenario.
run_installer() {
	env -u AQG_PORT PATH="${TMP}/stubs:${PATH}" AQG_INSTALL_ROOT="${root}" \
		SYSTEMCTL_LOG="${calls}" "$@" \
		bash "${REPO}/scripts/remote-install.sh" "${TMP}/binary" \
		"${REPO}/deploy/agent-quota-gateway.service" >"${out}" 2>&1
}

STARTED='(^| )(start|restart)( |$)'
RESTARTED='^restart agent-quota-gateway'
ENABLED='^enable agent-quota-gateway'

new_root fresh-no-tailscale
check 'fresh install succeeds' run_installer
check 'fresh install enables the unit' has "${calls}" "${ENABLED}"
check 'fresh install neither starts nor restarts' lacks "${calls}" "${STARTED}"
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
check 'upgrade restarts' has "${calls}" "${RESTARTED}"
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
