# Coverage

These numbers describe the services DevCloud registers, and they mean different
things. The service count alone is not a capability claim, so this page never
states it alone. It covers 462 AWS services and 10 others: six Azure services,
three GCP services and DevCloud's own identity service.

| Number | What it means | Today |
|---|---|---|
| **Registered** | The gateway routes the service, so a call sent to DevCloud reaches a provider instead of an `UnknownService` error. | **472** |
| **Serving ≥1 operation** | At least one operation returns a real, store-backed answer. | **469** |
| **Registered-only** | Routed, but every operation declines with a clean error. | **3** |
| **Compatibility-tested** | A boto3 test exercises the service in CI and passes. | **433** |

Per operation, from the [fidelity manifest](fidelity-manifest.md). Two
denominators, because [routing and depth are two targets](#the-target):

| Tier | Serving target | All registered |
|---|---|---|
| `hand-verified` | 3,356 | 3,360 |
| `stub` | 1,379 | 1,406 |
| `auto-crud` | 8,396 | 16,093 |
| `unimplemented` | 313 | 553 |
| **total known** | **13,444** | **21,412** |
| **hand-verified share** | **25.0%** | **15.7%** |
| `clientVerified` | 1,073 | 1,073 |

`clientVerified` counts the `hand-verified` operations that a passing compatibility
test calls with boto3. A `stub` operation answers without storing anything or
looking anything up, so DevCloud does not count it as implemented.

The **serving target** column is the depth promise: every registered service
except the 257 the [demand study](demand.md) found too little demand for. The **all
registered** column adds those 257 back, and with them 7,968 operations that
exist so an SDK call finds a provider, not because DevCloud promises to serve
them well.

So the two shares answer different questions, and reading the right-hand one as
a fidelity regression is the mistake this split exists to prevent. Registering
257 more services did not make any operation less faithful; it enlarged a
denominator. Of those operations, 4 are `hand-verified`. Eight
services that the engine cannot classify have a hand-written provider, mostly of
`stub`s, and that is the whole intended depth of the long tail. Promotion out of it happens
[on request, with a use case](fidelity-manifest.md#getting-an-operation-promoted).

> **Two targets, not one: routing is 472 of 472, depth is 215.** Every service
> AWS publishes is registered, so no AWS call sent to DevCloud fails as an
> unknown service. Depth is the separate, smaller promise: the 205 AWS services
> the evidence supports, plus the 10 services outside AWS. See
> [The target](#the-target).

How many answers match those recorded from AWS is measured separately, in
[evaluation.md](evaluation.md).

Every figure on this page is asserted against the binary by
`go test ./cmd/devcloud/`. Editing one here without the code moving fails CI, and
so does the reverse. See [Reproducing these numbers](#reproducing-these-numbers).

## Why a registered service can serve nothing

The generic [CRUD engine](crud-engine.md) needs two things: to know which
operation a request is for, and to recognise that operation as CRUD-shaped. The
second is the only blocker left.

**The protocol always says which operation**, and the engine reads every form:

| Protocol | Services | Operation name comes from |
|---|---|---|
| `rest-json` | 270 | HTTP method + path (`internal/shared/httproute`) |
| `json-1.1` | 101 | the `X-Amz-Target` header |
| `json-1.0` | 52 | the `X-Amz-Target` header |
| `query` | 15 | the `Action` form field |
| `rest-xml` | 4 | HTTP method + path |
| `ec2Query` | 1 | the `Action` form field (`ec2`) |
| `rpcv2Cbor` | 8 | the path / RPC-v2 routing |
| no in-tree model | 11 | n/a (hand-written providers) |

**The operation is not CRUD-shaped.** `GetThing`, `ListThings` and `CreateThing`
map onto a generic store. `ExecuteStatement`, `InvokeEndpoint` and
`QueryForecast` do not, and the engine refuses them rather than inventing an
answer. No protocol change reaches such a service. `forecastquery` and the two
SageMaker Runtime variants `sagemaker-runtime` and `sagemakerruntimehttp2` each
have a hand-written provider that serves at least one operation natively. Three
have none, so they are **registered-only** and decline every call: `codaaccess`
(`IssueGrantContext`), `sagemakergatewayruntime` and
`sagemakerinferencerouterruntime` (both only `Invoke*` operations). `rds-data` is served by a SQLite-backed query
engine added in Phase 1E.

EC2 (`ec2Query`) and Partner Central Revenue Measurement (`rpcv2Cbor`) originally had
protocols the parser did not read; both protocols and native CBOR serialization are now
supported.

Registering a service the engine cannot serve is deliberate. The alternative is
worse: an *unregistered* service is not routed, so the gateway answers every call
with a generic `UnknownService` 400. A registered-only service declines each
operation in AWS's own error vocabulary. What it must never do is fabricate a
success:
`test/compatibility/test_service_smoke.py::test_registered_only_service_declines_cleanly`
is the check that keeps that true.

Engine-*servable* is not the same as engine-*served*. The engine is entered only
when a provider returns `plugin.ErrUnhandledOp`, so a hand-written provider that
refuses unknown operations itself (`apigatewayv2`, `xray`) never reaches it. The
manifest records this per service as `EngineWired`.

## Why compatibility-tested is 433, not 462

`test/compatibility/test_service_smoke.py` parametrises over the generated
service list rather than a hand-written one, so a service cannot be registered
and quietly go untested, which is what 31 of them were until this was measured.

Twenty-nine AWS services are excluded, and none is a DevCloud gap. In every one it is botocore, not
DevCloud, that stops the request, so no answer DevCloud could give would change
the outcome. Each stays registered: the call is still answered locally instead
of reaching a billed AWS account.

**The pinned client library is older than the service** (25). The suite pins
botocore 1.43.114, which has clients for 6 of the 31 services added on
2026-12-24. Later releases have the rest but drop `finspace`, `finspace-data` and
`tnb`, which this suite still tests, so moving the pin is a separate decision.

**No client exists** (2). botocore publishes none for `sagemakerruntimehttp2` or
`transcribestreaming` (`sagemaker-runtime` and `transcribe` are different clients
with different APIs). No boto3 test can exist for a client that does not exist.

**The client exists but cannot be pointed at localhost** (2). `codecatalyst`
authenticates with a bearer token rather than SigV4, so botocore raises
`NoAuthTokenError` before the request is built. `cloudfront-keyvaluestore`
resolves its endpoint from a KVS ARN and so never honours `endpoint_url`.

All three sets are pinned in `test/compatibility/exclusions.json` and asserted, so
adding another is a deliberate edit that moves this figure with it.

## Contested signing names

A runtime or control-plane split-out signs with its parent's name, so `sagemaker`
is claimed by eleven services at once. Where exactly one claimant carries the name
as its own service ID, that service wins and the rest are borrowers; see
`codegen.BuildAliases`. Where none does, the request is handed to the group and
answered by the sibling whose route table models its method and path.

All four Lex clients sign as `lex` and none is named `lex`, so: `GET /bots` is
`lex-models`, `POST /bots` is `lexv2-models`, `/bot/.../session` is `lex-runtime`,
`/bots/.../botAliases/.../sessions/...` is `lexv2-runtime`. One route is claimed by two
siblings (`DeleteBot` at `DELETE /bots/{id}`), and it is refused rather than
guessed: deleting the wrong bot is worse than an honest error.

Three data planes are separated the same way without holding a single
CRUD-classifiable operation: `payment-cryptography-data`, `cloudsearch-domain`
and `kinesis-video-webrtc-storage` declare their own route tables through
`crud.RegisterRoutes`, so route matching tells them apart from the neighbour
whose signing name they borrow. No override names a winner; the model does.

## What counts as a service

Upstream publishes 459 model files, DevCloud keeps three more that AWS has
retired, and it counts **model files**, one
registered service each, because that is what an SDK client selects.
`boto3.client("sagemaker-runtime")` is a different client with a different API
from `boto3.client("sagemaker")`. The split-outs are real choices a caller makes,
not packaging artefacts.

## The target

DevCloud publishes **two** targets. They answer different questions, and reading
one as the other is the mistake this page exists to prevent.

- **Routing: every service AWS publishes, and it is met.** A registered service
  has a provider at `localhost:4747`; an unregistered one gets an `UnknownService`
  400 from the gateway. Neither leaves the machine. What keeps a call off a real,
  billable account is the client's endpoint setting, not registration: an SDK
  client without `endpoint_url` goes to AWS whatever DevCloud registers. Routing
  is not a capability claim.
- **Serving depth: 215 services, and it is met.** Depth is what costs, so for AWS
  it follows evidence of demand rather than the shape of AWS's catalogue. The
  study below is that evidence, and it still supports the 205 services decided on
  2026-09-05. The other 10 are the Azure, GCP and identity services, each written
  by hand and outside the study.

| Axis | Services | Governed by |
|---|---|---|
| **Routing target** | **472 / 472 - met** | every model AWS publishes is registered, plus 10 services outside AWS |
| **Serving target** | **215 - met** | the demand study below, sampled 2026-09-05 (205), plus 10 services outside AWS |
| Registered and engine-served, outside the serving target | 257 | no depth promise; see the [CRUD engine](crud-engine.md) |

### How the depth target was set

The old target was every service AWS publishes. It rested on an assumption nobody
had tested: that the services DevCloud does not register are services anyone
wants. Before committing to building ~283 of them, the assumption was tested
against three independent projects that each only add a service when someone
asks. It did not hold.

**Registering every service later did not overturn that decision.** What the study
refused was the *cost*: hand-building 283 services on the assumption someone
wanted them. The codegen scaffold removed that cost: registering the remaining
226 became a flag on `make codegen`, not a programme of work, and the services it
reached are served by the generic [CRUD engine](crud-engine.md) at engine
fidelity. So routing was taken because it turned out to be nearly free, and the
depth target stayed where the evidence put it, because it was never a count of
registrations; it is where DevCloud promises to be worth trusting.

**The rule was fixed before the numbers were seen**: four outcomes written down
in advance, including one for "the method itself failed", specifically so the
result could not be argued into whichever answer was most convenient. Full
evidence in [demand.md](demand.md); re-derive with
`python3 scripts/demand_rank.py`.

| Reading | Value |
|---|---|
| Missing services (`M`) | 283 |
| `M` built by all three projects | 8 |
| `M` built by at least two | **57 (20.1%)** |
| `M` built by exactly one | 111 |
| `M` built by none | 115 |
| DevCloud's own service requests, all time | **0** |

The rule kept the 100% depth target only if ≥60% of `M` had support ≥2, and
narrowed to a demand set if ≥100 did. 57 cleared neither bar, so the
pre-registered consequence applied: **the 100% depth claim is dropped and the
published depth target becomes the demand set.** All 57 are registered and serve
at least one operation: `rds-data`, the strongest-signal service in the set, is
now served by a SQLite-backed query engine (Phase 1E) rather than the generic
CRUD engine.

Four fifths of the AWS surface is surface that three projects with far more
history and staffing have collectively declined to build. That is what a long
tail looks like, and it is why the 257 carry no promise of depth: each is
registered and engine-served, so a call to one is answered locally in AWS's error
vocabulary instead of reaching a billed account, but nothing here commits to
making any of them faithful. That commitment follows demand, and the instrument
below is what measures it.

**What this verdict is not.** The three sources measure *emulator and provider
effort*, not user demand. They are a proxy, chosen because DevCloud had no
measurement of its own and the alternative was an unbounded wait. The instrument
below accrues the real thing.

## Service not supported?

DevCloud counts what it was asked for and could not route. Enable the admin API
(`admin.enabled: true`) and read:

```bash
curl -s localhost:4747/devcloud/api/unrouted | jq .
```

```json
{
  "services": [
    { "serviceId": "appflow", "count": 2,
      "firstSeen": "2026-09-05T17:54:25+09:00",
      "lastSeen": "2026-09-05T17:54:40+09:00" }
  ],
  "maxServiceIds": 1000,
  "droppedServiceIds": 0
}
```

The list also holds services that `DEVCLOUD_SERVICES` or a `services` block turned
off. Do not request those.

Paste that into a [service request](https://github.com/skyoo2003/devcloud/issues/new?template=service_request.yml).
One report outranks all three proxies, because it is demand rather than a
stand-in for it, and it is what moves a service from the 257 into the target.

Two ceilings, so the number is not read as more than it is:

1. **It is a floor, not a census.** `gateway.DetectProtocol` classifies a request
   it cannot identify as `("rest-xml", "s3")`, and S3 is registered, so an
   unrecognisable request is routed to S3 rather than counted as a miss. The case
   that matters is caught: a real SDK or CLI call to an unregistered service
   signs with that service's own name and misses the registry. Verified with
   boto3: `boto3.client("appflow")` is recorded as `appflow`.
2. **A non-zero `droppedServiceIds` means the list is incomplete.** Service IDs
   come from caller-controlled headers, so the collector caps how many distinct
   ones it holds and reports both the cap and what it dropped, rather than
   growing without bound or truncating in silence.

The counts live in memory and reset when the process does. Nothing is sent
anywhere.

## Runtime cost

Apple Silicon, `CGO_ENABLED=0`, measured at each step of the roadmap:

| | 105 services | 147 services | 205 services | 431 services |
|---|---|---|---|---|
| Binary | 30.8 MiB | 31.3 MiB | 33.1 MiB | **36.8 MiB** |
| Peak RSS (`/usr/bin/time -l`) | 57.3 MiB | 57.7 MiB | 43.7 MiB | **51.2 MiB** |
| Service startup | - | - | 49 ms for all 205 | **42 ms for all 431** |

The single-binary, zero-config property holds at 431 with room to spare. Startup
does not scale meaningfully with service count: registration is a map insert per
service in `init()`, and the generated type definitions are mostly
dead-code-eliminated by the linker, which is why 58 more services cost 1.8 MiB,
and why 226 more, nearly quadrupling the fleet, cost 3.7 MiB rather than the
7 MiB a linear reading of that figure predicts.

Two ceilings on the startup reading:

1. **It is timed from the first `service initialized` line to `DevCloud ready`**,
   so it covers bringing every service up, not the `init()` registration alone.
   That is the number an operator waits for.
2. **A first run costs about three times as much**: 118 to 148 ms across four
   measurements, against 42 ms once the data directories exist, because each of
   the 431 services creates its own on the way up. The cold path is the one to
   watch, and it is the one `cmd/devcloud/budget_test.go` reproduces.

Both readings predate deferred creation. The server now creates the core
services' databases at startup and every other service's on first use, so a first
run no longer pays for services nobody calls. A database that already exists is
still opened at startup, so damaged data is reported there. `budget_test.go`
opens everything at once, which is what makes it catch a broken migration.

**Startup is measured, not gated, and that is a deliberate retreat.** The gate
was written as a wall-clock ceiling and CI disproved it. The same path that takes
141 ms here took 2.048 s on a GitHub arm64 runner, and 1.414 s on the same runner
type one commit later, so the shared runner is roughly ten times slower *and*
swings 45% between runs on identical code. The regression worth catching is
smaller than that swing: a provider that starts opening a file or a database per
service at startup costs 1.2x to 2x, because that is what 431 extra file opens
are worth. A ceiling that survives the variance cannot fail on the regression.
Saying the figure is measured is cheaper than claiming a gate that cannot fire.

What `budget_test.go` *does* assert on every run is that every registered service comes
up at all. `main.go` initializes the long tail non-fatally, so a service that is
registered but can no longer initialize would otherwise degrade to a warning in a
log nobody reads. The timing is logged beside it, and becomes an assertion when
you name a budget on a machine whose speed you know:

```
DEVCLOUD_STARTUP_BUDGET=300ms go test ./cmd/devcloud/
```

That is how the figures above are re-taken per release.

The binary size *is* gated, because size does not vary with how busy a runner is.
CI fails the build past **45 MiB**. At 472 services the build measures 41 MiB on
linux/amd64 and 38 MiB on linux/arm64, so the remaining 4 MiB is genuine slack
rather than a correction for anything. The 31 services added on 2026-12-24 cost
0.3 MiB of that. That build keeps its symbol table and debug info; release
archives, `make build` and the container image strip both and are about a quarter
smaller. The ceiling is a decision; if it starts failing, find what grew
before raising it.

The RSS readings were taken on different days and are not a controlled
comparison. Read them as "memory is not the constraint" rather than as a saving;
what they agree on is the shape: memory is dominated by the runtime and the
store, not by how many services are registered.

## Keeping up with upstream

The 462 AWS services are vendored from 451 Smithy models, and AWS keeps changing
them. A [weekly workflow](../.github/workflows/smithy-sync.yml) refreshes
them, except the three AWS has retired, and opens a pull request. What that review costs was measured once, on
**2026-09-06**:

| Reading | Value |
|---|---|
| Vendored models refreshed | 194 (of 451 vendored today) |
| Models that changed | 93 |
| Of those, models that added or removed an operation | 32 |
| Of those, models that changed only documentation | 0 |
| Net change in known operations | 12,407 to 12,660 |
| Generated files that moved | 134 |
| Wall-clock to download 194 models | 1 min 53 s |

**This is one sample, and it is not one week of churn.** The 93 models that
changed were all vendored 141 days earlier; the other 101 were vendored the day
before, and not one of them changed. So the reading is an accumulated backlog,
and the weekly rate is still unknown.

**And it was taken at 194 models, not 451.** The vendored set has since more than
doubled, so the diff a reviewer faces is larger than anything measured here by
roughly the same factor, and the operation counts in the table predate the 6,763
operations the long tail brought with it. What does not change is the shape of
the review: it is driven by which operations moved, not by how many files did.
Reducing that cost rather than restating it is tracked separately.

What the sample does settle is the *shape* of the work. None of the 93 was
documentation-only, so no sync can be waved through on the assumption that AWS
only reworded things. Thirty-two services gained operations (`ec2` alone gained
46), which moves the manifest and makes the published-figure gate fail on
purpose. That failure is still what triggers the review; what it no longer costs
is the arithmetic. The sync re-derives every figure on this page and commits the
result into its own pull request, and the body states which ones moved. What a
person still owes is the judgement: whether those operations should have moved,
and any sentence a number cannot carry. Re-derive by hand with
`DEVCLOUD_UPDATE_DOCS=1 go test ./cmd/devcloud/ -run TestUpdatePublishedFigures`,
and read which operations moved with `python3 scripts/model_churn.py --upstream`.

## Reproducing these numbers

```bash
make codegen             # regenerate the manifest from the models
make stats               # registered services and hand-written operations
go test ./cmd/devcloud/  # asserts every number on this page against the binary
make test-compat         # the compatibility-tested number, over the AWS services
```

Every figure comes from `internal/generated/fidelity/manifest_gen.go` and nothing
else, so it cannot drift from what the binary serves. It cannot drift from *this
page* either: nine tests compare the two, in both directions:

| Test | Gates |
|---|---|
| `TestPublishedCoverageMatchesTheBinary` | the four service counts |
| `TestPublishedOperationTiersMatchTheManifest` | the operation tiers, in both denominators |
| `TestPublishedFidelityShareMatchesTheManifest` | the `hand-verified` share of each |
| `TestPublishedLongTailProseMatchesTheManifest` | the long-tail figures the prose states in words |
| `TestFidelityManifestQuotesTheSameShare` | that [the manifest page](fidelity-manifest.md) states the same share |
| `TestPublishedTargetTableMatchesTheBinary` | the target table's arithmetic, and that its 215 is the denominator the tier table divides by |
| `TestRegisteredOnlyServicesAreNamedInTheDocs` | that a service serving nothing is named here |
| `TestOtherDocsQuoteTheSameFigure` | that `README.md` and `docs/README.md` agree |
| `TestDemandSetIsRegistered` | that all 57 demand-set services are still registered |
