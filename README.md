# tsukimi

A simple third-party Jellyfin client for Linux (fork of [tsukinaha/tsukimi](https://github.com/tsukinaha/tsukimi)).

- Built with GTK4 / libadwaita (`gtk4-rs`) and `mutsumi` (`wl-proxy` + `mpv` embedding)
- License: [GPL-3.0](./LICENSE)

## Installation

See upstream packaging (Flathub, Fedora COPR, Arch AUR / `archlinuxcn`, AOSC, Gentoo, Nix) or build from source:

```bash
meson setup build
meson compile -C build
```

## MPV Config

See [MPV manual](https://mpv.io/manual/master/#files).

## Credits

- [tsukinaha/tsukimi](https://github.com/tsukinaha/tsukimi)
- [GTK4-RS](https://github.com/gtk-rs/gtk4-rs) · [MPV](https://github.com/mpv-player/mpv) · [Adwaita](https://gitlab.gnome.org/GNOME/libadwaita/)
