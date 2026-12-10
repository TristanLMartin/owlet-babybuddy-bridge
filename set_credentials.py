#!/usr/bin/env python3
"""Interactively set Owlet login fields in the private Compose environment."""

from getpass import getpass
import os
from pathlib import Path
import tempfile


def env_value(value: str) -> str:
    """`value` written for a Compose .env file so that Compose reads it back exactly.

    Values are single-quoted: Compose reads those literally, with no ${VAR} / $VAR interpolation and no
    escape sequences, so non-ASCII text, ", `, #, spaces and backslashes stay as they are. The one escape
    it understands inside single quotes is \\' for a quote. Compose can't read a backslash directly before
    a quote, or at the very end, from single quotes, so only such values are double-quoted instead, with
    \\, " and $ escaped (Compose would interpolate an unescaped $ there and decode other escapes).
    Multi-line values and control characters are refused."""
    if any(ord(c) < 32 and c != "\t" or c == "\x7f" for c in value):
        raise ValueError("it must be a single line without control characters")
    if "\\'" in value or value.endswith("\\"):
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"').replace("$", "\\$") + '"'
    return "'" + value.replace("'", "\\'") + "'"


def main():
    path = Path(__file__).with_name(".env")
    if not path.is_file():
        raise SystemExit(f"Private configuration missing: {path}")
    email = input("Owlet Dream App account email: ").strip()
    password = getpass("Owlet Dream App password (input hidden): ")
    if not email or not password:
        raise SystemExit("Email and password must be nonempty")
    replacements = {}
    for key, label, value in (("OWLET_EMAIL", "email", email), ("OWLET_PASSWORD", "password", password)):
        try:
            replacements[key] = env_value(value)
        except ValueError as ex:
            raise SystemExit(f"Not saved: this {label} can't be written to .env: {ex}.") from None
    lines = path.read_text(encoding="utf-8").splitlines()
    seen = set()
    for i, line in enumerate(lines):
        key, sep, _ = line.partition("=")
        if sep and key in replacements:
            lines[i] = key + "=" + replacements[key]
            seen.add(key)
    for key in replacements.keys() - seen:
        lines.append(key + "=" + replacements[key])
    fd, temporary = tempfile.mkstemp(prefix=".env-", dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            out.write("\n".join(lines) + "\n")
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
    print("Saved Owlet credentials privately. SYNC_ENABLED remains false.")


if __name__ == "__main__":
    main()
