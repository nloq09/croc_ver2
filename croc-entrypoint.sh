#!/bin/sh
set -e

if [ -n "${CROC_PASS_FILE:-}" ]; then
    if [ -n "${CROC_PASS:-}" ]; then
        echo "Set only CROC_PASS_FILE or CROC_PASS" >&2
        exit 1
    fi
    pass_size=$(wc -c < "$CROC_PASS_FILE")
    if [ "$pass_size" -lt 1 ] || [ "$pass_size" -gt 4096 ]; then
        echo "Relay password file must contain 1..4096 bytes" >&2
        exit 1
    fi
    CROC_PASS=$(cat "$CROC_PASS_FILE")
    if [ -z "$CROC_PASS" ]; then
        echo "Relay password file is empty" >&2
        exit 1
    fi
    export CROC_PASS
fi

if [ -n "${CROC_SECRET_FILE:-}" ]; then
    if [ -n "${CROC_SECRET:-}" ]; then
        echo "Set only CROC_SECRET_FILE or CROC_SECRET" >&2
        exit 1
    fi
    secret_size=$(wc -c < "$CROC_SECRET_FILE")
    if [ "$secret_size" -lt 1 ] || [ "$secret_size" -gt 4096 ]; then
        echo "Invitation file must contain 1..4096 bytes" >&2
        exit 1
    fi
    CROC_SECRET=$(cat "$CROC_SECRET_FILE")
    if [ -z "$CROC_SECRET" ]; then
        echo "Invitation file is empty" >&2
        exit 1
    fi
    export CROC_SECRET
fi

has_option() {
    option=$1
    shift
    for argument do
        case "$argument" in
            "$option"|"$option"=*)
                return 0
                ;;
        esac
    done
    return 1
}

service=
case "${1:-}" in
    web|croc-web|serve)
        service=web
        shift
        ;;
esac

if [ -z "$service" ]; then
    for argument do
        case "$argument" in
            relay)
                service=relay
                break
                ;;
        esac
    done
fi

relay_ports=${CROC_RELAY_PORTS:-${CROC_PORTS:-}}

case "$service" in
    web)
        if [ -n "${STORE_DIR:-}" ] && ! has_option --store-dir "$@"; then
            set -- "$@" --store-dir "$STORE_DIR"
        fi
        if [ -n "$relay_ports" ] && ! has_option --ports "$@"; then
            set -- "$@" --ports "$relay_ports"
        fi
        if [ -n "${SITE_URL:-}" ]; then
            set -- "$@" "$SITE_URL"
        fi
        ;;
    relay)
        if [ -n "$relay_ports" ] && ! has_option --ports "$@"; then
            set -- "$@" --ports "$relay_ports"
        fi
        ;;
esac

# Both native CLIs consume CROC_PASS through their existing environment flag.
# Keep the password out of process arguments.

if [ "$service" = web ]; then
    exec /croc-web "$@"
fi

exec /croc "$@"
