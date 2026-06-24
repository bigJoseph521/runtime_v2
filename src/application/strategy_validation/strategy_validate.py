from __future__ import annotations

import re
import sys
from typing import TypedDict
from pathlib import Path
import hashlib
import subprocess
from dataclasses import dataclass, asdict
import json

def file_sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(8192):
            h.update(chunk)
    return h.hexdigest()

def sha256_check(file_path: str, value: str) -> bool:
    return file_sha256(file_path) == value

# We use mypy to check SDK compatibility
MYPY_ERROR_REGEX = re.compile(
    r"^(?P<file>.*):"
    r"(?P<row>\d+):"
    r"(?:(?P<column>\d+):)?"
    r"\s*error:\s*"
    r"(?P<message>.*?)(?:\s+\[[^\]]+\])?$"
)


@dataclass(frozen=True, slots=True)
class TypeCheckError:
    type: str
    message: str
    file: str
    row: int
    column: int | None

def check_folder_with_mypy(folder_path: str | Path) -> str:
    folder = Path(folder_path).resolve()

    if not folder.is_dir():
        error = TypeCheckError(
            type="CHECK_ERROR",
            message=f"Folder does not exist: {folder}",
            file=str(folder),
            row=0,
            column=None,
        )
        return json.dumps([asdict(error)], indent=2)

    excluded_directories = {
        ".git",
        ".mypy_cache",
        ".pytest_cache",
        ".venv",
        "__pycache__",
        "venv",
    }

    python_files = sorted(
        path.relative_to(folder)
        for path in folder.rglob("*.py")
        if not any(
            part in excluded_directories
            for part in path.relative_to(folder).parts
        )
    )

    if not python_files:
        return "[]"

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mypy",

            # Ignore mypy.ini, pyproject.toml and setup.cfg so that
            # external configuration cannot exclude strategy files.
            "--config-file=",

            # Check bodies even when functions have no annotations.
            "--check-untyped-defs",

            # Support folders that do not contain __init__.py.
            "--explicit-package-bases",

            "--python-executable",
            sys.executable,
            "--show-column-numbers",
            "--hide-error-context",
            "--hide-error-codes",
            "--no-error-summary",
            "--no-pretty",
            "--no-color-output",
            "--no-incremental",

            # Explicitly pass every Python file to mypy.
            *(str(path) for path in python_files),
        ],
        cwd=folder,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )

    output = "\n".join(
        stream.strip()
        for stream in (result.stdout, result.stderr)
        if stream.strip()
    )

    errors: list[TypeCheckError] = []

    for line in output.splitlines():
        match = MYPY_ERROR_REGEX.match(line.strip())

        if match is None:
            continue

        errors.append(
            TypeCheckError(
                type="TYPE_ERROR",
                message=match.group("message").strip(),
                file=match.group("file"),
                row=int(match.group("row")),
                column=(
                    int(match.group("column"))
                    if match.group("column")
                    else None
                ),
            )
        )

    if result.returncode not in (0, 1) or (
        result.returncode == 1 and not errors
    ):
        errors.append(
            TypeCheckError(
                type="CHECK_ERROR",
                message=output or "Mypy execution failed",
                file=str(folder),
                row=0,
                column=None,
            )
        )

    return json.dumps(
        [asdict(error) for error in errors],
        indent=2,
        ensure_ascii=False,
    )