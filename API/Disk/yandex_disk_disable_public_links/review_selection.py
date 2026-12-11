"""Parse exclusions and read review commands without requiring Enter after Esc."""

import codecs
import os
import re
import sys


class ReviewError(ValueError):
    """The review command does not identify an unambiguous selection."""


def parse_exclusions(command: str, resources: list[dict]) -> set[int]:
    """Return stable, one-based plan numbers; reject the whole invalid command.

    A command contains comma/space-separated numbers or ranges, or exactly one
    ``public_url`` from the plan. Numbers refer to the original resource order,
    even when some resources have already been excluded.
    """
    if not isinstance(command, str) or not command.strip():
        raise ReviewError("Введите номера, например 1, 3-5, или одну точную ссылку из CSV.")
    command = command.strip()
    matches = [number for number, row in enumerate(resources, 1)
               if row.get("public_url") == command]
    if len(matches) > 1:
        raise ReviewError("Эта ссылка встречается несколько раз. Укажите номер из CSV.")
    if matches:
        return {matches[0]}
    if "://" in command:
        raise ReviewError("Ссылка не найдена в плане. Скопируйте одну ссылку целиком из CSV.")

    # Normalize spaces around a range, then validate every token before expansion.
    normalized = re.sub(r"(?<=[0-9])\s*[-–—]\s*(?=[0-9])", "-", command)
    comma_parts = normalized.split(",")
    if any(not part.strip() for part in comma_parts):
        raise ReviewError("Пустой элемент списка. Пример: 1, 3-5.")
    tokens = [token for part in comma_parts for token in part.split()]
    limit = len(resources)
    limit_text = str(limit)

    def number(value):
        digits = value.lstrip("0") or "0"
        # Compare lengths first: huge numbers must not reach int() or range().
        if (digits == "0" or len(digits) > len(limit_text)
                or (len(digits) == len(limit_text) and digits > limit_text)):
            raise ReviewError(f"Номер вне плана. Допустимые номера: 1–{limit}.")
        return int(digits)

    intervals = []
    for token in tokens:
        if not re.fullmatch(r"[0-9]+(?:-[0-9]+)?", token):
            raise ReviewError("Некорректный список. Используйте номера 1, 3-5 или одну ссылку.")
        bounds = token.split("-")
        first = number(bounds[0])
        last = number(bounds[-1])
        if first > last:
            raise ReviewError("В диапазоне сначала укажите меньший номер: например 3-5.")
        intervals.append((first, last))
    result = set()
    for first, last in intervals:
        result.update(range(first, last + 1))
    return result


def _edit_line(read_key, write, newline):
    """Small append/backspace editor shared by POSIX and Windows consoles."""
    characters = []
    while True:
        key = read_key()
        if key in ("\r", "\n"):
            write(newline)
            return "".join(characters)
        if key == "\x1b":
            write(newline)
            return key
        if key == "\x03":
            write("^C" + newline)
            raise KeyboardInterrupt
        if key == "\x04":
            write(newline)
            raise EOFError
        if key in ("\x08", "\x7f"):
            if characters:
                characters.pop()
                write("\b \b")
        elif key == "\x15":  # Ctrl+U: erase the current command.
            write("\b \b" * len(characters))
            characters.clear()
        elif key == "\t":
            characters.append(" ")
            write(" ")
        elif key and key.isprintable():
            characters.append(key)
            write(key)


def _read_posix(prompt):
    import select
    import termios
    import tty

    fd = sys.stdin.fileno()
    previous = termios.tcgetattr(fd)
    decoder = codecs.getincrementaldecoder(sys.stdin.encoding or "utf-8")("replace")

    def write(value):
        sys.stdout.write(value)
        sys.stdout.flush()

    def character():
        while True:
            data = os.read(fd, 1)
            if not data:
                raise EOFError
            value = decoder.decode(data)
            if value:
                return value

    def available():
        # Esc alone cancels in at most 40 ms; an arrow sequence is consumed.
        return bool(select.select([fd], [], [], 0.04)[0])

    def read_key():
        key = character()
        if key != "\x1b" or not available():
            return key
        prefix = character()
        if prefix not in ("[", "O"):
            return "\x1b"
        # CSI / SS3 arrows, Home/End, Delete and bracketed-paste markers. Do not
        # turn their suffixes into text (or accidentally into confirmation).
        for _ in range(64):
            if not available():
                return ""
            suffix = character()
            if len(suffix) != 1 or not 0x20 <= ord(suffix) <= 0x7e:
                return "\x1b"
            if 0x40 <= ord(suffix) <= 0x7e:
                return ""
        return "\x1b"

    write(prompt)
    try:
        tty.setraw(fd)
        return _edit_line(read_key, write, "\r\n")
    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, previous)


def _read_windows(prompt):
    import msvcrt

    def write(value):
        sys.stdout.write(value)
        sys.stdout.flush()

    def read_key():
        key = msvcrt.getwch()
        if key in ("\x00", "\xe0"):
            msvcrt.getwch()  # Ignore arrows and other extended-key codes.
            return ""
        return key

    write(prompt)
    return _edit_line(read_key, write, "\n")


def read_command(prompt) -> str:
    """Read a review line. Esc returns ``'\x1b'`` without requiring Enter.

    Non-terminal input uses the standard input() fallback. Terminal settings
    are restored on success, cancellation, EOF, interruption and exceptions.
    """
    if not sys.stdin.isatty():
        return input(prompt)
    if os.name == "nt":
        return _read_windows(prompt)
    return _read_posix(prompt)
