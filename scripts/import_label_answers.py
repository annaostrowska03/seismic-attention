"""Imports labels typed in a text file into the labelled sample (bsky_label_sample.csv).

Instead of Excel, the labels can be typed in a plain text file, data/processed/labels/annotation.txt
(not in Git). It has one block per post, in sample_id order. A block starts with a line
"=== <sample_id> / <last sample_id> ===" and ends with a line "ODP:" ("answer"), where the labeller
types two codes and an optional note, separated by commas:

    ODP: b,e
    ODP: h,?,not sure it is about yesterday's quake

    author  h = human, o = org, b = bot, ? = unsure
    topic   e = event, g = general, n = other, ? = unsure

The answer may also go on the line below "ODP:". Codes are case-insensitive and may have spaces around
them; the note is everything after the second comma. Lines before the first block (a cheat sheet) are
ignored.

The whole file is checked first: one answer for every row of the CSV, block numbers equal to the
sample_id column and in the same order, only the codes above, author first. On any problem the script
prints the list, with post numbers, and writes nothing. Otherwise it saves a copy of the CSV next to it
(bsky_label_sample.backup-<date>-<time>.csv) and writes the full words of LABELLING_GUIDE.md (human,
event, ...) into the columns author, topic and note; every other byte of the file stays as it was.
Labels already in the CSV are overwritten, and the changed ones are listed. The written file is read
back with seismic_attention.evaluation.read_labels (the reader of the evaluation scripts); if it does
not give the typed labels, the copy is put back.

Usage (repository root):
    python scripts/import_label_answers.py --check    # only checks, writes nothing
    python scripts/import_label_answers.py            # checks, backs up the CSV, writes the labels
    python scripts/import_label_answers.py --annotation <txt> --sample <csv>   # other files (top-up)
"""
import argparse
import csv
import io
import os
import re
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from make_label_sample import excel_safe  # noqa: E402
from seismic_attention.evaluation import ALLOWED, read_labels  # noqa: E402

LABELS_DIR = ROOT / "data" / "processed" / "labels"
ANNOTATION_FILE = LABELS_DIR / "annotation.txt"
SAMPLE_FILE = LABELS_DIR / "bsky_label_sample.csv"

AUTHOR_CODES = {"h": "human", "o": "org", "b": "bot", "?": "unsure"}
TOPIC_CODES = {"e": "event", "g": "general", "n": "other", "?": "unsure"}
LABEL_COLUMNS = ("author", "topic", "note")
BLOCK_HEADER = re.compile(r"^===\s*(\d+)\s*/\s*\d+\s*===")
ANSWER_LINE = re.compile(r"^\s*ODP\s*:(.*)$", re.IGNORECASE)
DELIMITERS = (";", ",", "\t")
LISTED_CHANGES = 30

Labels = Tuple[str, str, str]  # author, topic, note
Span = Tuple[int, int]  # start and end of a field in the text of the CSV


# ---------------------------------------------------------------- the text file

class Block(NamedTuple):
    """One post in the text file: its number, the line of its header and the lines below it."""
    sample_id: int
    line: int
    lines: List[Tuple[int, str]]  # (line number, text)


def split_blocks(text: str) -> List[Block]:
    """The blocks of the text file; lines before the first header are left out."""
    blocks: List[Block] = []
    for number, line in enumerate(text.split("\n"), start=1):
        line = line.rstrip("\r")
        header = BLOCK_HEADER.match(line)
        if header:
            blocks.append(Block(int(header.group(1)), number, []))
        elif blocks:
            blocks[-1].lines.append((number, line))
    return blocks


def answer_of(block: Block) -> Tuple[str, Optional[str]]:
    """(answer, problem) of a block; the answer is "" while the post is not labelled yet."""
    post = f"post {block.sample_id} (line {block.line})"
    at = [i for i, (_, line) in enumerate(block.lines) if ANSWER_LINE.match(line)]
    if not at:
        return "", f"{post}: no 'ODP:' line"
    if len(at) > 1:
        lines = ", ".join(str(block.lines[i][0]) for i in at)
        return "", f"{post}: {len(at)} 'ODP:' lines (lines {lines}), keep one"
    answer = ANSWER_LINE.match(block.lines[at[0]][1]).group(1).strip()
    below = [(number, line.strip()) for number, line in block.lines[at[0] + 1:] if line.strip()]
    if not answer and below:
        answer = below.pop(0)[1]  # the answer typed on the line below "ODP:"
    if below:
        number, line = below[0]
        return "", (f"{post}: text after the answer in line {number}: {line[:40]!r}; "
                    f"a note goes on the answer line, after the second comma")
    return answer, None


def decode(sample_id: int, answer: str) -> Tuple[Optional[Labels], Optional[str]]:
    """The full words of an answer like "h,e" or "b, n, a note", or a problem."""
    post = f"post {sample_id}"
    parts = answer.split(",", 2)
    if len(parts) < 2:
        return None, f"{post}: {answer!r} needs two codes separated by a comma, author first (e.g. 'h,e')"
    author, topic = parts[0].strip().lower(), parts[1].strip().lower()
    note = parts[2].strip() if len(parts) > 2 else ""
    if author in AUTHOR_CODES and topic in TOPIC_CODES:
        return (AUTHOR_CODES[author], TOPIC_CODES[topic], note), None
    if author in TOPIC_CODES and topic in AUTHOR_CODES:
        return None, f"{post}: '{author},{topic}' is in the wrong order, author first: '{topic},{author}'"
    wrong = []
    if author not in AUTHOR_CODES:
        wrong.append(f"author code {author!r} is not one of {', '.join(AUTHOR_CODES)}")
    if topic not in TOPIC_CODES:
        wrong.append(f"topic code {topic!r} is not one of {', '.join(TOPIC_CODES)}")
    return None, f"{post}: {'; '.join(wrong)} (order: author,topic,note)"


def ranges(numbers: Sequence[int]) -> str:
    """1, 2, 3, 5, 7, 8 -> "1-3, 5, 7-8"."""
    groups: List[List[int]] = []
    for number in sorted(numbers):
        if groups and number == groups[-1][1] + 1:
            groups[-1][1] = number
        else:
            groups.append([number, number])
    return ", ".join(str(first) if first == last else f"{first}-{last}" for first, last in groups)


def check_answers(text: str, sample_ids: Sequence[int]) -> Tuple[Dict[int, Labels], List[str]]:
    """The labels typed for the posts of the sample and the list of problems (empty if all is well)."""
    known = set(sample_ids)
    labels: Dict[int, Labels] = {}
    problems: List[str] = []
    not_labelled: List[int] = []
    header_line: Dict[int, int] = {}
    order: List[Tuple[int, int]] = []  # (sample_id, line) of the known blocks, as they appear
    blocks = split_blocks(text)
    if not blocks:
        return {}, ["no block '=== <number> / <last> ===' found: is this the right file?"]
    for block in blocks:
        if block.sample_id in header_line:
            problems.append(f"post {block.sample_id}: two blocks (lines {header_line[block.sample_id]} "
                            f"and {block.line})")
            continue
        header_line[block.sample_id] = block.line
        if block.sample_id not in known:
            problems.append(f"post {block.sample_id} (line {block.line}): no such sample_id in the CSV")
            continue
        order.append((block.sample_id, block.line))
        answer, problem = answer_of(block)
        if problem:
            problems.append(problem)
        elif not answer:
            not_labelled.append(block.sample_id)
        else:
            decoded, problem = decode(block.sample_id, answer)
            if problem:
                problems.append(problem)
            else:
                labels[block.sample_id] = decoded
    missing = [sample_id for sample_id in sample_ids if sample_id not in header_line]
    if missing:
        problems.append(f"no block for {len(missing)} post(s) of the CSV: {ranges(missing)}")
    expected = [sample_id for sample_id in sample_ids if sample_id in header_line]
    for (found, line), wanted in zip(order, expected):
        if found != wanted:
            problems.append(f"blocks out of sample_id order: line {line} is post {found}, post {wanted} "
                            f"expected there")
            break
    if not_labelled:
        problems.append(f"no answer yet for {len(not_labelled)} post(s): {ranges(not_labelled)}")
    return labels, problems


# ---------------------------------------------------------------- the CSV

def field_spans(text: str, delimiter: str) -> List[List[Span]]:
    """Start and end of every field of every record of a CSV text ("" quoting); line ends are left out.

    A quote opens a quoted field only at the start of a field (as in csv.reader); a line end inside
    quotes belongs to the field.
    """
    records: List[List[Span]] = []
    fields: List[Span] = []
    start = i = 0
    quoted = False
    while i < len(text):
        char = text[i]
        if quoted:
            if char == '"' and text[i + 1:i + 2] == '"':
                i += 2
                continue
            quoted = char != '"'
        elif char == '"' and i == start:
            quoted = True
        elif char == delimiter:
            fields.append((start, i))
            start = i + 1
        elif char in "\r\n":
            fields.append((start, i))
            records.append(fields)
            fields = []
            if char == "\r" and text[i + 1:i + 2] == "\n":
                i += 1
            start = i + 1
        i += 1
    if quoted:
        raise ValueError("a quoted field is not closed")
    if start < len(text) or fields:
        fields.append((start, len(text)))
        records.append(fields)
    return records


def field_value(text: str, span: Span) -> str:
    start, end = span
    raw = text[start:end]
    if len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"':
        return raw[1:-1].replace('""', '"')
    return raw


def csv_field(value: str, delimiter: str) -> str:
    """A value as csv.writer writes it (quoted only when it holds the delimiter, a quote or a line end)."""
    if any(char in value for char in (delimiter, '"', "\r", "\n")):
        return '"' + value.replace('"', '""') + '"'
    return value


class Table(NamedTuple):
    """The labelled sample as read: raw bytes, text, delimiter, columns and the spans of its rows."""
    raw: bytes
    text: str
    delimiter: str
    columns: Dict[str, int]
    header: List[Span]
    rows: List[List[Span]]  # data rows only; blank lines are left out
    sample_ids: List[int]

    def value(self, row: List[Span], column: str) -> str:
        return field_value(self.text, row[self.columns[column]])

    def other_cells(self) -> List[List[str]]:
        """The header and every cell outside the columns author, topic and note."""
        skip = {self.columns[column] for column in LABEL_COLUMNS}
        return [[field_value(self.text, span) for i, span in enumerate(record) if i not in skip]
                for record in [self.header] + self.rows]


def read_table(path: Path) -> Table:
    """Reads the sample CSV (UTF-8, with or without BOM); raises ValueError if it cannot be filled safely."""
    raw = path.read_bytes()
    try:
        text = raw.decode("utf-8")  # a BOM stays in the text as "\ufeff", so the bytes can be rebuilt
    except UnicodeDecodeError:
        raise ValueError("not UTF-8 (was it saved by Excel as plain CSV?); use the backup or "
                         "save it as 'CSV UTF-8'") from None
    first_line = text.lstrip("\ufeff").split("\n")[0]
    delimiter = max(DELIMITERS, key=first_line.count)
    # blank lines: one empty field here, an empty list from csv.reader
    records = [r for r in field_spans(text, delimiter) if not (len(r) == 1 and r[0][0] == r[0][1])]
    try:
        expected = [r for r in csv.reader(io.StringIO(text, newline=""), delimiter=delimiter) if r]
    except csv.Error as error:
        raise ValueError(f"not a readable CSV ({error})") from None
    if [[field_value(text, span) for span in r] for r in records] != expected:
        raise ValueError("its fields could not be located safely (unusual quoting); nothing changed")
    if not records:
        raise ValueError("the file is empty")
    names = [field_value(text, span).lstrip("\ufeff").strip().lower() for span in records[0]]
    columns = {name: names.index(name) for name in ("sample_id",) + LABEL_COLUMNS if name in names}
    missing = [name for name in ("sample_id",) + LABEL_COLUMNS if name not in columns]
    if missing:
        raise ValueError(f"no column {', '.join(missing)} in the header")
    rows = records[1:]
    width = max(columns.values()) + 1
    sample_ids: List[int] = []
    for number, row in enumerate(rows, start=2):
        raw_id = field_value(text, row[columns["sample_id"]]).strip()
        if len(row) < width:
            raise ValueError(f"row {number} (sample_id {raw_id}) has {len(row)} fields, {width} needed")
        try:
            sample_ids.append(int(raw_id))
        except ValueError:
            raise ValueError(f"row {number}: sample_id {raw_id!r} is not a number") from None
    repeated = [sample_id for sample_id, n in Counter(sample_ids).items() if n > 1]
    if repeated:
        raise ValueError(f"sample_id repeated: {ranges(repeated)}")
    return Table(raw, text, delimiter, columns, records[0], rows, sample_ids)


def filled_text(table: Table, labels: Dict[int, Labels]) -> str:
    """The CSV text with only the fields author, topic and note replaced."""
    edits: List[Tuple[int, int, str]] = []
    for sample_id, row in zip(table.sample_ids, table.rows):
        author, topic, note = labels[sample_id]
        values = (author, topic, excel_safe(note) if note else "")
        for column, value in zip(LABEL_COLUMNS, values):
            start, end = row[table.columns[column]]
            edits.append((start, end, csv_field(value, table.delimiter)))
    pieces: List[str] = []
    position = 0
    for start, end, value in sorted(edits):
        pieces += [table.text[position:start], value]
        position = end
    pieces.append(table.text[position:])
    return "".join(pieces)


def changes(table: Table, labels: Dict[int, Labels]) -> Tuple[int, List[str]]:
    """(cells filled that were empty, list of label cells whose old value is replaced by another one)."""
    filled, replaced = 0, []
    for sample_id, row in zip(table.sample_ids, table.rows):
        for column, new in zip(LABEL_COLUMNS, labels[sample_id]):
            old = table.value(row, column).strip()
            if not old and new:
                filled += 1
            elif old != new:
                replaced.append(f"post {sample_id}: {column} {old!r} -> {new!r}")
    return filled, replaced


def verify(path: Path, expected: bytes, table: Table, labels: Dict[int, Labels]) -> List[str]:
    """Problems of the written file: other bytes, labels read back differently, other cells changed."""
    if path.read_bytes() != expected:
        return ["the file on disk differs from what was written"]
    try:
        after = read_table(path)
    except ValueError as error:
        return [f"the written file cannot be read back: {error}"]
    found, problems = read_labels(path)
    result = [message for _, message in problems]
    result += [f"post {sample_id}: read back as {found.get(sample_id)}"
               for sample_id, (author, topic, note) in sorted(labels.items())
               if found.get(sample_id) != {"author": author, "topic": topic, "note": note.strip()}]
    if after.other_cells() != table.other_cells():
        result.append("cells outside author, topic and note changed")
    return result


def backup_path(path: Path) -> Path:
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    candidate = path.with_name(f"{path.stem}.backup-{stamp}{path.suffix}")
    n = 2
    while candidate.exists():
        candidate = path.with_name(f"{path.stem}.backup-{stamp}-{n}{path.suffix}")
        n += 1
    return candidate


def replace_bytes(path: Path, data: bytes) -> None:
    """Writes the file through a temporary file in the same folder, so it is never half written."""
    temporary = path.with_name(path.name + ".tmp")
    try:
        with open(temporary, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


def counts_line(labels: Dict[int, Labels]) -> str:
    parts = []
    for index, column in enumerate(("author", "topic")):
        counted = Counter(values[index] for values in labels.values())
        parts.append(f"{column}: " + ", ".join(f"{word} {counted[word]}" for word in ALLOWED[column]))
    notes = sum(1 for values in labels.values() if values[2])
    return "; ".join(parts) + f"; notes: {notes}"


# ---------------------------------------------------------------- main

def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Import the labels typed in annotation.txt into the "
                                                 "labelled sample CSV.")
    parser.add_argument("--annotation", type=Path, default=ANNOTATION_FILE, help="the text file with the answers")
    parser.add_argument("--sample", type=Path, default=SAMPLE_FILE, help="the sample CSV to fill")
    parser.add_argument("--check", action="store_true", help="only check the answers, write nothing")
    args = parser.parse_args(argv)
    if hasattr(sys.stdout, "reconfigure"):  # notes and pasted text must not break printing in a console
        sys.stdout.reconfigure(errors="backslashreplace")

    try:
        table = read_table(args.sample)
    except (OSError, ValueError) as error:
        print(f"cannot use {args.sample}: {error}")
        return 1
    try:
        text = args.annotation.read_text(encoding="utf-8-sig")
    except OSError as error:
        print(f"cannot read {args.annotation}: {error}")
        return 1
    except UnicodeDecodeError:
        print(f"cannot read {args.annotation}: not UTF-8 (save it as UTF-8)")
        return 1

    labels, problems = check_answers(text.replace("\r\n", "\n"), table.sample_ids)
    if problems:
        print(f"{args.annotation.name}: {len(problems)} problem(s), nothing written:")
        for problem in problems:
            print(f"  {problem}")
        print(f"answers that can be imported: {len(labels)} of {len(table.sample_ids)}")
        return 1
    print(f"{args.annotation.name}: {len(labels)} answers for {len(table.sample_ids)} posts, all valid")
    print(f"  {counts_line(labels)}")
    filled, replaced = changes(table, labels)
    if args.check:
        print(f"check only: nothing written ({filled} empty cells would be filled, {len(replaced)} labels "
              f"changed); run without --check to import")
        return 0

    backup = backup_path(args.sample)
    expected = filled_text(table, labels).encode("utf-8")
    try:
        with open(backup, "xb") as handle:
            handle.write(table.raw)
    except OSError as error:
        print(f"cannot save the copy {backup}: {error}; nothing changed")
        return 1
    try:
        replace_bytes(args.sample, expected)
    except OSError as error:
        print(f"cannot write {args.sample}: {error} (is it open in Excel?); nothing changed, "
              f"the copy {backup.name} is identical")
        return 1
    problems = verify(args.sample, expected, table, labels)
    if problems:
        replace_bytes(args.sample, table.raw)
        print(f"the written file did not check out, the original is back ({backup.name} is the same):")
        for problem in problems[:LISTED_CHANGES]:
            print(f"  {problem}")
        return 1
    print(f"written: {args.sample} ({filled} empty cells filled, {len(replaced)} labels changed)")
    for line in replaced[:LISTED_CHANGES]:
        print(f"  {line}")
    if len(replaced) > LISTED_CHANGES:
        print(f"  ... and {len(replaced) - LISTED_CHANGES} more")
    print(f"copy of the file before the import: {backup}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
