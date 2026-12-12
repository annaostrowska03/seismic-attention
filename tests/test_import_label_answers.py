"""scripts/import_label_answers.py: labels typed in a text file go into the sample CSV, nothing else changes.

Every file here is made up (tmp_path); the real sample is never read.
"""
import csv
import io

from import_label_answers import (AUTHOR_CODES, TOPIC_CODES, check_answers, decode, field_spans, field_value,
                                  main, ranges)
from make_label_sample import SAMPLE_COLUMNS
from seismic_attention.evaluation import ALLOWED, read_labels

LINK = "https://bsky.app/profile/did:plc:abc/post/"
ROWS = [  # like the rows of make_label_sample.py: quotes, the delimiter, " ⏎ ", other scripts, empty cells
    ["1", "2025-02-20 15:21", "ja", "地震！ ⏎ 大丈夫？", "前の投稿", "", LINK + "1", "", "", ""],
    ["2", "2025-03-01 08:00", "", 'He said "quake"; then left', " -starts with a dash", "x;y", LINK + "2", "", "", ""],
    ["3", "2025-07-30 23:59", "pl", "Trzęsienie ziemi, ⏎ żółć", "", "", LINK + "3", "", "", ""],
    ["4", "2025-12-08 14:15", "en", "", "", "", LINK + "4", "", "", ""],
]
CHEAT_SHEET = "Codes: h = human, o = org, b = bot, ? = unsure\nODP: b,e   <- an example, not a post\n\n"


def csv_bytes(rows):
    """The sample file as make_label_sample.py writes it: ";", CRLF, UTF-8 with BOM."""
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, delimiter=";")
    writer.writerow(SAMPLE_COLUMNS)
    writer.writerows(rows)
    return ("\ufeff" + buffer.getvalue()).encode("utf-8")


def block(sample_id, answer, below=""):
    return (f"=== {sample_id} / 4 ===  (2025-01-01 00:00 UTC, en)\nPOST: a post\nINNE POSTY KONTA: brak\n"
            f"LINK: {LINK}{sample_id}\nODP:{answer}\n{below}\n")


def files(tmp_path, *blocks):
    sample = tmp_path / "bsky_label_sample.csv"
    sample.write_bytes(csv_bytes(ROWS))
    annotation = tmp_path / "annotation.txt"
    annotation.write_text(CHEAT_SHEET + "".join(blocks), encoding="utf-8")
    return sample, annotation, ["--annotation", str(annotation), "--sample", str(sample)]


def test_import_writes_the_labels_and_keeps_every_other_byte(tmp_path, capsys):
    sample, _, args = files(tmp_path, block(1, " h,e"), block(2, ' B , N , a note; with "quotes", commas'),
                            block(3, "", below="o,?"), block(4, " ?,g,-not sure"))
    original = sample.read_bytes()

    assert main(args) == 0

    labels = [["human", "event", ""], ["bot", "other", 'a note; with "quotes", commas'],
              ["org", "unsure", ""], ["unsure", "general", " -not sure"]]  # a leading "-" gets a space for Excel
    assert sample.read_bytes() == csv_bytes([row[:7] + new for row, new in zip(ROWS, labels)])
    found, problems = read_labels(sample)
    assert problems == [] and found[2] == {"author": "bot", "topic": "other", "note": 'a note; with "quotes", commas'}
    assert found[4] == {"author": "unsure", "topic": "general", "note": "-not sure"}
    [backup] = tmp_path.glob("bsky_label_sample.backup-*.csv")
    assert backup.read_bytes() == original
    assert "4 answers for 4 posts" in capsys.readouterr().out


def test_check_only_writes_nothing(tmp_path, capsys):
    sample, _, args = files(tmp_path, block(1, " h,e"), block(2, " b,n"), block(3, " o,g"), block(4, " h,?"))
    original = sample.read_bytes()

    assert main(["--check"] + args) == 0

    assert sample.read_bytes() == original
    assert sorted(p.name for p in tmp_path.iterdir()) == ["annotation.txt", "bsky_label_sample.csv"]
    out = capsys.readouterr().out
    assert "author: human 2, org 1, bot 1, unsure 0" in out and "nothing written" in out


def test_problems_are_listed_with_the_post_number_and_nothing_is_written(tmp_path, capsys):
    sample, _, args = files(tmp_path, block(1, " e,h"), block(2, " x,e"), block(3, " h"), block(4, ""))
    original = sample.read_bytes()

    assert main(args) == 1

    out = capsys.readouterr().out
    assert "post 1: 'e,h' is in the wrong order, author first: 'h,e'" in out
    assert "post 2: author code 'x' is not one of h, o, b, ?" in out
    assert "post 3: 'h' needs two codes separated by a comma" in out
    assert "no answer yet for 1 post(s): 4" in out
    assert "4 problem(s), nothing written" in out and "answers that can be imported: 0 of 4" in out
    assert sample.read_bytes() == original
    assert not list(tmp_path.glob("*.backup-*"))


def test_block_numbers_must_match_the_sample_ids():
    text = block(1, " h,e") + block(3, " h,e") + block(2, " h,e") + block(2, " b,e") + block(9, " h,e")

    labels, problems = check_answers(text, [1, 2, 3, 4])

    assert sorted(labels) == [1, 2, 3]
    assert problems[0].startswith("post 2: two blocks (lines 13 and 19)")
    assert problems[1].startswith("post 9 (line 25): no such sample_id")
    assert problems[2] == "no block for 1 post(s) of the CSV: 4"
    assert problems[3] == "blocks out of sample_id order: line 7 is post 3, post 2 expected there"
    assert check_answers("only a cheat sheet\nODP: h,e\n", [1])[1] == [
        "no block '=== <number> / <last> ===' found: is this the right file?"]
    assert ranges([9, 1, 2, 3, 5, 8]) == "1-3, 5, 8-9"


def test_answer_codes_spaces_case_and_note():
    assert decode(5, "H , E") == (("human", "event", ""), None)
    assert decode(5, "o,n,note, with, commas") == (("org", "other", "note, with, commas"), None)
    assert decode(5, "?,?,") == (("unsure", "unsure", ""), None)
    assert decode(5, "h,x") == (None, "post 5: topic code 'x' is not one of e, g, n, ? (order: author,topic,note)")
    assert decode(5, "?,h") == (None, "post 5: '?,h' is in the wrong order, author first: 'h,?'")
    assert decode(5, "h e")[0] is None


def test_answer_below_the_odp_line_and_text_in_the_wrong_place():
    text = (block(1, "", below="h,g") + block(2, " b,e", below="forgot the note")
            + block(3, " h,e").replace("ODP: h,e", "ODP: h,e\nODP: b,e") + block(4, " h,e").replace("ODP:", "ANS:"))

    labels, problems = check_answers(text, [1, 2, 3, 4])

    assert labels == {1: ("human", "general", "")}
    assert problems[0].startswith("post 2 (line 7): text after the answer in line 12: 'forgot the note'")
    assert problems[1] == "post 3 (line 13): 2 'ODP:' lines (lines 17, 18), keep one"
    assert problems[2] == "post 4 (line 20): no 'ODP:' line"


def test_codes_give_the_words_of_the_labelling_guide():
    assert sorted(AUTHOR_CODES.values()) == sorted(ALLOWED["author"])
    assert sorted(TOPIC_CODES.values()) == sorted(ALLOWED["topic"])


def test_field_spans_agree_with_csv_reader():
    text = '\ufeffa;b;c\r\n1;"x;y";"say ""hi"""\r\n2;;\n\n3;"two\r\nlines";end'
    values = [[field_value(text, span) for span in record] for record in field_spans(text, ";")]

    assert values[3] == [""]  # the blank line; csv.reader gives an empty list for it
    assert values[:3] + values[4:] == [r for r in csv.reader(io.StringIO(text, newline=""), delimiter=";") if r]
    assert values[4] == ["3", "two\r\nlines", "end"]


def test_a_second_import_overwrites_and_lists_the_changes(tmp_path, capsys):
    sample, annotation, args = files(tmp_path, block(1, " h,e"), block(2, " h,e"), block(3, " h,e"), block(4, " h,e"))
    assert main(args) == 0
    annotation.write_text(annotation.read_text(encoding="utf-8").replace(
        "post/2\nODP: h,e", "post/2\nODP: b,e,same template"), encoding="utf-8")

    assert main(args) == 0

    out = capsys.readouterr().out
    assert "(8 empty cells filled, 0 labels changed)" in out  # the first import
    assert "(1 empty cells filled, 1 labels changed)\n  post 2: author 'human' -> 'bot'" in out
    assert read_labels(sample)[0][2] == {"author": "bot", "topic": "event", "note": "same template"}
    assert len(list(tmp_path.glob("bsky_label_sample.backup-*.csv"))) == 2


def test_a_csv_not_in_utf8_is_refused(tmp_path, capsys):
    _, _, args = files(tmp_path, block(1, " h,e"))
    sample = tmp_path / "bsky_label_sample.csv"
    ansi = "sample_id;text;author;topic;note\r\n1;żółć;;;\r\n".encode("cp1250")  # Excel "CSV" on Polish Windows
    sample.write_bytes(ansi)

    assert main(args) == 1

    assert "not UTF-8" in capsys.readouterr().out and sample.read_bytes() == ansi
