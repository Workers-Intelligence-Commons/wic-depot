"""The order of a snapshot's texts (depot.order), cut into pieces when they are long."""

from depot import NewText, ids, order, pieces
from depot.ids import export_key


def repository(files: int, file_characters: int) -> str:
    """A repository as the depot holds one, as one text: each file a line `=== <path>` and its lines."""
    line = "the quick brown fox jumps over the lazy dog\n"
    return "".join(f"=== src/file{n}.c\n" + line * (file_characters // len(line)) for n in range(files))


def long_depot(make_depot, me, *more):
    """A depot of 200 short texts and a repository about 3.4 times pieces.LENGTH long, cut into 4 pieces, and the
    texts more, all admitted: (the depot, the short texts' ids, the repository's, the ids of more)."""
    depot = make_depot()
    [repo] = depot.add([NewText(text=repository(12, 300_000), licenses=("CC0-1.0",), title="A repository",
                                tags=("code",))], me)
    short = depot.add([NewText(text=f"the dog {n}", licenses=("CC0-1.0",), tags=("en",)) for n in range(200)], me)
    added = depot.add(list(more), me) if more else []
    depot.decide("admitted", "true", me)
    return depot, short, repo, added


def snapshot_of(depot) -> dict:
    """The depot's last snapshot, with its summary; one made now when it has none."""
    made = [one for one in depot.snapshots() if one["owner"] == depot.name()]
    return depot.snapshot(made[-1]["name"]) if made else depot.create_snapshot()


def test_a_text_of_more_pieces_than_a_16_bit_number_holds_comes_as_every_one_of_its_pieces(make_depot, me,
                                                                                           monkeypatch):
    # pieces of 16 characters cut a text a little over schema.LONG long into more than 32,767 pieces, as pieces
    # of pieces.LENGTH cut a text of more than 32 billion characters
    depot = make_depot()
    content = "a line\n" * 160_000
    [text] = depot.add([NewText(text=content, licenses=("CC0-1.0",))], me)
    depot.decide("admitted", "true", me)
    monkeypatch.setattr(pieces, "LENGTH", 16)
    count = pieces.count(len(content))
    assert count > 1 << 16
    snapshot = snapshot_of(depot)

    made = order.of(depot, snapshot["id"])

    assert sorted(made.piece.tolist()) == list(range(count))
    assert [made.place(at) for at in range(len(made))] == sorted(made.place(at) for at in range(len(made)))
    # a walk goes on right after the place of a piece numbered past any 16-bit number
    at = made.piece.tolist().index(count - 1)
    assert made.start(list(made.place(at)[:1]) + ["depot", *made.place(at)[2:]]) == at + 1


def test_the_long_texts_are_found_from_the_long_contents_never_from_every_text(make_depot, me):
    # the real depot holds tens of millions of texts: the order finds the long ones before it walks, through the
    # index of long content versions, each read at its bound
    depot, _, repo, _ = long_depot(make_depot, me)
    snapshot = snapshot_of(depot)
    reader = depot.db.reader()
    traced = []
    reader.exec_trace = lambda cursor, sql, bindings: traced.append((sql, bindings)) or True

    made = order.of(depot, snapshot["id"])

    reader.exec_trace = None
    assert [ids.make("depot", number) for _, number in made.long] == [repo]
    [(sql, bindings)] = [one for one in traced if "content_lists_long" in one[0]]
    plan = [row[3] for row in reader.execute(f"EXPLAIN QUERY PLAN {sql}", bindings or ())]
    assert any(one.startswith("SCAN content_lists USING") and "content_lists_long" in one for one in plan), plan


def test_the_order_sorts_by_key_owner_number_and_piece_whatever_the_key_bits_its_sort_shares(make_depot, me,
                                                                                            monkeypatch):
    # the sort keeps a key's high bits beside an entry's position, and puts in order the entries whose high bits
    # are the same; with two high bits left, nearly every entry ties, and the order is still the one of the keys
    depot, short, repo, _ = long_depot(make_depot, me)
    snapshot = snapshot_of(depot)

    def listed(made):
        return [(made.text(at), int(made.piece[at])) for at in range(len(made))]
    usual = order.of(depot, snapshot["id"])
    monkeypatch.setattr(order, "LOW_BITS", 62)
    tied = order.of(depot, snapshot["id"])

    names = [(text, order.WHOLE) for text in short] + [(repo, n) for n in range(4)]
    wanted = sorted(names, key=lambda one: (export_key(one[0] if one[1] < 0 else pieces.name(*one)),
                                            one[0].encode(), ids.number(one[0]), one[1]))
    assert listed(usual) == listed(tied) == wanted
    # each place found again by its key alone: a walk goes on right after it
    assert all(usual.start(list(usual.place(at)[:1]) + ["depot", *usual.place(at)[2:]]) == at + 1
               for at in range(len(usual)))
