---
name: verify-dynamodb-writes
description: Check every order in which concurrent DynamoDB writes can interleave in DevCloud's real handlers. Use before finishing any change to internal/services/dynamodb (PutItem, UpdateItem, DeleteItem, BatchWriteItem, TransactWriteItems, TransactGetItems, PartiQL writes, ExecuteTransaction, condition or update expressions, the item store) or to internal/storage/sqlite, and when fixing lost updates, conditional writes or transaction atomicity.
---

# Verify DynamoDB writes

**Property.** Concurrent item requests give the same responses and the same table as running them one at a time in some order, and a transaction that returns an error writes nothing.

**Harm when it breaks.** Two clients both win the same "create if absent" lock, counters lose increments, and a cancelled transaction leaves half its writes, so an app that is correct on AWS fails on DevCloud, or a buggy one passes.

## Run it

From the repo root:

```bash
.claude/skills/verify-dynamodb-writes/check.sh
```

It takes about 30 seconds: three processes, one per starting table. While iterating, add `-test.short`: it skips the three-request scenarios. Run it without `-test.short` before you finish. There is nothing to install: `go.mod` pins Go and SQLite. The `verify` build tag keeps it out of `go test ./...`.

Read all three `VERDICT` lines, not only the exit code:

| Verdict | Meaning |
|---|---|
| `PASS` | No order breaks the property, within the scope below. |
| `ONLY KNOWN FINDINGS (n open)` | Your change added no break. The n breaks in the known list are still in the code. Exits 1 on purpose. |
| `NEW BREAK` | Your change broke something. Each one is printed as steps. |
| `KNOWN LIST OUT OF DATE` | Known breaks are gone and nothing new broke. See "After a fix". |

`TestVerifyCheckerCanPass` must always pass. It puts one lock around every request and expects no break that needs two requests. If it fails, the checker is wrong, not the handlers.

## Read a break

```
start: {"a":{"v":"1"}}
[A] DeleteItem(a, if v=1)
[B] DeleteItem(a, if v=1)
  1. [A] DeleteItem  SELECT data  handleDeleteItem (provider.go:454) > GetItem (store.go:480)
  2. [B] DeleteItem  SELECT data  handleDeleteItem (provider.go:454) > GetItem (store.go:480)
  3. [B] DeleteItem  DELETE FROM  handleDeleteItem (provider.go:474) > DeleteItem (store.go:517)
  4. [A] DeleteItem  DELETE FROM  handleDeleteItem (provider.go:474) > DeleteItem (store.go:517)
got:     both return 200
allowed: one returns 200, the other ConditionalCheckFailedException
```

Each numbered line is one step, with the handler line that issued it. This example is from before the handlers took a lock. Look for the point where one request acts on a value that another request has since changed. Add `-show-known` to the command to print the steps of the known findings too.

## Real bug or checker error

The checker runs the real handlers on real SQLite, so the steps in a trace did happen. Only two things can be wrong:

1. **The expected behavior.** Each entry in `requests` in `interleaving_verify_test.go` puts a wire body next to a `spec` function that says what DynamoDB does with it. If the AWS documentation disagrees with `spec`, fix `spec`. If it agrees, the handler has a bug. Never change `spec` to match the handler.
2. **What counts as one step.** One step is one SQL read, or one write transaction from its first write to its commit. That holds because SQLite in WAL mode (`sqlite.Open` in `internal/storage/sqlite/store.go`) allows one writer at a time and readers see only committed data. It stops holding if item state moves out of SQLite, for example into an in-memory cache.

The check stops with a message when it can no longer see every step: a handler starts its own goroutine that issues SQL, uses prepared statements, or issues a raw `BEGIN`. Extend the hooks in the test at the place the message names. `DEADLOCK` means every unfinished request waits on a Go mutex: a real bug.

To confirm a break over HTTP, launch the server with the `verify-devcloud` skill and send the same requests from many clients at once.

## What it covers

Last confirmed to describe the code at commit `3c3ec9011f4cb00964a4283aa729fe82165f5b91`.

| File | Functions |
|---|---|
| `internal/services/dynamodb/provider.go` | `HandleRequest`, `handlePutItem`, `handleUpdateItem`, `handleDeleteItem`, `handleBatchWriteItem` (puts), `write`, `handleTransactWriteItems`, `handleTransactGetItems`, `allOrNothing` |
| `internal/services/dynamodb/update.go` | `updater`, `apply` (`SET`, `ADD`) |
| `internal/services/dynamodb/partiql.go` | `handleExecuteStatement`, `handleExecuteTransaction`, `executePartiQL`, `runPartiQL` |
| `internal/services/dynamodb/expression.go` | `condition`, for `=` and `attribute_not_exists` |
| `internal/services/dynamodb/store.go` | `GetItem`, `PutItem`, `DeleteItem`, `Atomically`, `inTx`, `query`, `queryItems` |
| `internal/storage/sqlite/store.go` | `Open` |

See whether covered code changed since then, including uncommitted edits:

```bash
git diff --stat 3c3ec9011f4cb00964a4283aa729fe82165f5b91 -- internal/services/dynamodb/provider.go internal/services/dynamodb/update.go internal/services/dynamodb/partiql.go internal/services/dynamodb/expression.go internal/services/dynamodb/store.go internal/storage/sqlite/store.go
```

Any output means: run the check, then read the diff for a new write path, a new kind of shared state, or a changed promise that `requests` does not describe. Replace the commit in this section, in both places, only after you have confirmed that the check still describes the code at the new commit. A green run alone does not confirm that.

**Scope.** 14 requests on items `a` and `b` of one table with only a partition key, from three starting tables: empty, `a` with v=1, and `a` and `b` with v=1. Every single request, every pair and every triple, in every order of steps. A request that is wrong alone is left out of pairs and triples, and a broken pair is left out of triples. The summary lines count what was skipped, so fixing a finding widens the check.

**Not covered.** Secondary indexes, stream records, sort keys. `Query`, `Scan`, `BatchGetItem`, batch deletes, PartiQL `INSERT`, `DELETE` and `SELECT`, `BatchExecuteStatement`. Table operations running next to item writes. Four or more requests at once. Races on Go memory between two SQL steps. Whether a request that starts after another has finished sees its result. Crashes and durability. The HTTP gateway.

## What keeps the property true

- `HandleRequest` holds `DynamoDBProvider.mu` for the whole request: shared for the listed reads, exclusive for every other operation. An operation that writes must never be added to the read list.
- `allOrNothing` runs `handleTransactWriteItems` and `handleExecuteTransaction` in one SQLite transaction and rolls back unless the response is 200. A new transaction operation must go through it.

## Known findings

None. `internal/services/dynamodb/testdata/interleaving_known.txt` is empty. When a break is found and not fixed yet, it goes there, one line each, and its cause goes here.

## After a fix, or an intended change

- **You fixed a finding.** Run without `-test.short`. If the verdict is `KNOWN LIST OUT OF DATE`, rewrite the list and update "Known findings" above:

  ```bash
  CGO_ENABLED=0 go test -tags verify -count=1 -v -run TestVerifyInterleavings ./internal/services/dynamodb -args -write-known
  ```

  Then read `git diff` on the list. Lines may only disappear. The one exception: fixing a request that was wrong alone brings it into pairs, which can show breaks that were hidden before. Report those lines as findings.
- **You see `NEW BREAK`.** Do not use `-write-known` to silence it. Fix the code, or report the break to the user.
- **You added a write path or changed what a request promises.** Add or edit its entry in `requests`: the wire body, and the `spec` taken from the AWS documentation. Then break the new handler on purpose, for example by skipping its condition, and check that you get `NEW BREAK`.
