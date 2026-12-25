# Fuzzing and property tests

In a P2P network every byte a node reads was chosen by someone else. These
tests check properties that must hold for **any** input, not only for the
examples we thought of. Each entry follows the same structure: target,
property, result, fix.

Tools: Go's built-in coverage-guided fuzzer (`go test -fuzz`) and
[Hypothesis](https://hypothesis.readthedocs.io) for Python.

## Summary

| # | Target | Result |
|---|---|---|
| 1 | Go message framing (`ReadMessage`) | No failure in 1.8M inputs |
| 2 | Go Merkle tree | Root collision: different chunk lists, same root (fixed) |
| 3 | Python message decoder | Unhandled `TypeError` on valid JSON that is not an object (fixed) |

---

## 1. Message framing (Go)

**Target:** `ReadMessage` / `WriteMessage`, in
`go/internal/core/message_fuzz_test.go`.

**Property:** no input causes a panic. If a message decodes, encoding it,
decoding it and encoding it again produces the same bytes.

**Result:** passed. 1,846,958 inputs in 60 seconds, 310 of them reaching
new code paths.

**Fix:** none needed. See the limitation about memory below.

---

## 2. Merkle tree (Go)

**Target:** `NewMerkleTree`, `Proof` and `VerifyProof`, in
`go/internal/transfer/merkle_fuzz_test.go`.

**Property:** every valid proof verifies, a forged leaf never does, and two
different chunk lists never have the same root.

**Result:** failed on the third part.

```
different chunk lists, same root: 13 vs 9 chunks
a="0000000000000"
b="000000000"
```

**Root cause:** when a level had an odd number of nodes, the last one was
paired with itself. That makes the duplication invisible in the root:
`[a b c]` and `[a b c c]` have the same one. Bitcoin had the same flaw
(CVE-2012-2459).

Reading the code because of this finding exposed a second flaw, which the
fuzzer did not hit: leaves and internal nodes were hashed the same way, so
a 64-byte chunk containing `left || right` has the same hash as that
internal node. The list `[ab, cd]` had the same root as `[a b c d]`.

**Impact:** `FetchFile` trusts a manifest once its chunk list matches the
root. A malicious node could publish a different manifest for an existing
root, and the downloader would accept a file that is not the original. The
attacker could not choose arbitrary content: only files derived from the
original tree, with repeated chunks or with internal hashes as data.

**Fix**, following the approach of RFC 6962 (Certificate Transparency):

- Domain separation: leaves are hashed as `SHA-256(0x00 || leaf)` and
  internal nodes as `SHA-256(0x01 || left || right)`.
- An odd node is carried up to the next level unchanged, never duplicated.
- `FetchFile` also checks the reassembled size against the manifest.

**Regression tests:** `TestMerkle_DuplicatedLastLeafChangesRoot`,
`TestMerkle_InternalNodeCannotPoseAsLeaf`, and the failing input saved in
`go/internal/transfer/testdata/fuzz/FuzzMerkle/`, which runs on every
`go test`.

**Compatibility:** the same file now has a different root than before, so
nodes with the old and the new code cannot fetch each other's files.

---

## 3. Message decoder (Python)

**Target:** `Message.from_json`, in `python/tests/test_wire_props.py`.

**Property:** any input either decodes or fails with an error the node
handles (`ValueError`, `KeyError`). Valid messages survive a round trip.

**Result:** the round trip passed; the error property failed. Hypothesis
reduced the failures to the smallest possible inputs: `0` and `null`.

**Root cause:** both are valid JSON but not objects, so `body["type"]`
raised `TypeError`, which the connection code does not expect.

**Impact:** low. The connection was still closed and cleaned up, because
the cleanup runs in a `finally` block, but the error surfaced as an
unhandled exception instead of a normal disconnection.

**Fix:** `from_json` checks that the message is an object and that `type`,
`id`, `from` and `payload` have the right types, and raises `ValueError`
otherwise.

---

## Known limitations

- **Memory use is not covered.** `ReadMessage` allocates the announced
  length (up to 10 MB) before the data arrives, so a peer can make a node
  reserve memory by sending only length prefixes. A fuzzer looks for
  failures, not for resource abuse.
- **Deeply nested JSON (Python).** Input such as 200,000 `[` characters
  raises `RecursionError`, which is not handled as a normal decoding error
  either. The tests did not find it because they generate small inputs.
- **Fake manifests can still block a download.** They can no longer pass
  as the original, but `FetchFile` only tries the first manifest it
  receives, so a wrong one makes the fetch fail.
- **Short runs.** 60 seconds per target finds shallow bugs; passing is
  evidence, not proof. The fuzzers run manually. CI only replays the saved
  inputs, as part of `go test`.

## Reproduce

```bash
cd go
go test -fuzz=FuzzReadMessage -fuzztime=60s ./internal/core/
go test -fuzz=FuzzMerkle -fuzztime=60s ./internal/transfer/

cd ../python
source .venv/bin/activate
pytest tests/test_wire_props.py -v
```