#!/usr/bin/env sh
# Installs the latest ZQLZ release into ~/.local:
#   curl -fsSL https://raw.githubusercontent.com/samurmaykrr/zqlz/main/script/install.sh | sh
# ZQLZ_VERSION=0.0.12 pins a release. ZQLZ_BUNDLE_PATH installs a local tarball.
set -eu

main() {
    case "$(uname -s)" in
        Linux) ;;
        Darwin)
            echo "On macOS, install with Homebrew:"
            echo "    brew tap samurmaykrr/zqlz && brew trust samurmaykrr/zqlz && brew install --cask zqlz"
            exit 1
            ;;
        *)
            echo "Unsupported platform: $(uname -s)"
            exit 1
            ;;
    esac

    case "$(uname -m)" in
        x86_64 | amd64) arch="x86_64" ;;
        *)
            echo "No ZQLZ build for $(uname -m) yet."
            exit 1
            ;;
    esac

    temp="$(mktemp -d "${TMPDIR:-/tmp}/zqlz-XXXXXX")"
    trap 'rm -rf "$temp"' EXIT
    tarball="$temp/zqlz-linux-$arch.tar.gz"

    if [ -n "${ZQLZ_BUNDLE_PATH:-}" ]; then
        cp "$ZQLZ_BUNDLE_PATH" "$tarball"
    else
        if [ -n "${ZQLZ_VERSION:-}" ]; then
            url="https://github.com/samurmaykrr/zqlz/releases/download/v${ZQLZ_VERSION#v}/zqlz-linux-$arch.tar.gz"
        else
            url="https://github.com/samurmaykrr/zqlz/releases/latest/download/zqlz-linux-$arch.tar.gz"
        fi
        echo "Downloading $url"
        if command -v curl >/dev/null 2>&1; then
            curl -fL --progress-bar "$url" -o "$tarball"
        elif command -v wget >/dev/null 2>&1; then
            wget -q --show-progress -O "$tarball" "$url"
        else
            echo "Could not find curl or wget"
            exit 1
        fi
    fi

    app="$HOME/.local/zqlz.app"
    rm -rf "$app"
    mkdir -p "$HOME/.local" "$HOME/.local/bin" "$HOME/.local/share/applications"
    tar -xzf "$tarball" -C "$HOME/.local"
    rm -f "$app/zqlz-editor.debug"

    ln -sf "$app/bin/zqlz" "$HOME/.local/bin/zqlz"

    desktop="$HOME/.local/share/applications/zqlz.desktop"
    sed -e "s|^Exec=zqlz|Exec=$app/bin/zqlz|" \
        -e "s|^TryExec=zqlz|TryExec=$app/bin/zqlz|" \
        -e "s|^Icon=zqlz|Icon=$app/share/icons/hicolor/512x512/apps/zqlz.png|" \
        "$app/share/applications/zqlz.desktop" > "$desktop"
    if command -v update-desktop-database >/dev/null 2>&1; then
        update-desktop-database "$HOME/.local/share/applications" >/dev/null 2>&1 || true
    fi

    if command -v ldd >/dev/null 2>&1; then
        missing="$(ldd "$app/libexec/zqlz-editor" 2>/dev/null | sed -n 's/^[[:space:]]*\(.*\) => not found$/\1/p')"
        if [ -n "$missing" ]; then
            echo "Warning: ZQLZ needs these libraries, which your system is missing:"
            echo "$missing" | sed 's/^/    /'
            echo "Install them with your package manager or ZQLZ won't start."
        fi
    fi

    if [ "$(command -v zqlz 2>/dev/null)" = "$HOME/.local/bin/zqlz" ]; then
        echo "ZQLZ installed. Run it with: zqlz"
    else
        echo "ZQLZ installed to ~/.local/bin/zqlz, which isn't on your PATH. Add it with:"
        case "${SHELL:-}" in
            *zsh) echo "    echo 'export PATH=\$HOME/.local/bin:\$PATH' >> ~/.zshrc" ;;
            *fish) echo "    fish_add_path -U \$HOME/.local/bin" ;;
            *) echo "    echo 'export PATH=\$HOME/.local/bin:\$PATH' >> ~/.bashrc" ;;
        esac
    fi
}

main "$@"
