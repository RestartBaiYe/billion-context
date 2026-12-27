/**
 * #9570 regression (fold side, the U-gate half): a ledger row that survived
 * the fold and got the kernel's `ts` stamp attached when a later turn
 * presented it to the kernel must NOT turn the NEXT fold's U into a 500.
 *
 * Mechanism (issue #9570): capture rows booked record-at-generation carry no
 * `ts` in their ledger bytes (#7577 D3 — the ledger's nowMs clock and the
 * kernel's tsStamps never meet, #9332). Before #9570 the fold retired such
 * un-echoed rows by absence, so they could never re-enter a fold; with
 * absence-retirement gone they survive, a later turn's view rebuild presents
 * them, the stamp node (kernel/src/compress.ts createStampTimestampsNode)
 * mints a first-observed `ts`, and the next fold's re-render differs from
 * the ledger bytes by `ts` alone. buildFoldDeltaOps' strict byte comparison
 * emits a U; without the isTsOnlyU drop the armed U-gate threw
 * (EgressInvariantFaultError → 500) on EVERY subsequent fold — the
 * permanent-500 loop #9570 is closing, reproduced exactly.
 *
 * The fix: isTsOnlyU drops the U (the ts is a server-managed render
 * decoration — the render path re-attaches it from tsStamps, the ledger
 * never needs to store it), symmetric to #8856's tag-only drop. Content
 * drift still faults loudly.
 *
 * End-to-end reproduction pin: tests/egress-switch-fold-db.test.ts (#7684
 * items 6-8) — the two-fold switch flow that went red on a5afdb942.
 */
process.env.BILI_PERSIST_ZSTD = "0";
process.env.BILI_CONFIG_FILE = "/nonexistent-hermetic-9570-ts.json";
process.env.BILI_STORAGE_UNIFIED = "full";
process.env.BILI_TEST_FORCE_FULL_DDL = "1";
process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";

import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import {
    recordEgressTurnDelta,
    recordEgressFoldDelta,
    buildFoldDeltaOps,
    isTsOnlyU,
    EgressInvariantFaultError,
    EgressIdentityFaultError,
    type EgressOpLogStore,
    type EgressSourceMsg,
} from "../src/storage/egress-record.ts";
import type { EgressOp, EgressViewRow } from "../src/storage/egress-state.ts";

setRegistryForTest({});
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bili-egress-9570-ts-"));

function openStore(): EgressOpLogStore {
    const s = new SessionStore({ dir: path.join(dir, "sessions"), enabled: true, debounceMs: 15 });
    _setStoreForTest(s);
    const st = s.egressOpLogStore();
    assert.ok(st, "unified egress op-log store present");
    return st;
}
const SRC = (id: string, text: string, role: "user" | "assistant" = "user"): EgressSourceMsg =>
    ({ id, role, contentType: "text", text } as EgressSourceMsg);
const row = (rid: number, obj: unknown): EgressViewRow =>
    ({ rid, msgid: `r${rid}`, bytes: JSON.stringify(obj) } as unknown as EgressViewRow);
const badRow = (rid: number, bytes: string): EgressViewRow =>
    ({ rid, msgid: `r${rid}`, bytes } as unknown as EgressViewRow);
const u = (rid: number, obj: unknown): EgressOp =>
    ({ type: "U", rid, bytes: JSON.stringify(obj) } as unknown as EgressOp);

let now = 1_000;
function turn(st: EgressOpLogStore, sid: string, msgs: EgressSourceMsg[]): EgressViewRow[] {
    return recordEgressTurnDelta({
        store: st,
        sessionId: sid,
        prev: st.egressStateView(sid),
        baseSeq: st.egressStateMaxSeq(sid),
        conversation: msgs,
        systemText: "SYS",
        nowMs: (now += 1_000),
        armed: true,
        reanchor: false,
    });
}

test("#9570-A: isTsOnlyU exempts ONLY a ts-only byte difference (narrow, loud on everything else)", () => {
    const base = { id: "r5", role: "assistant", text: "MARKERS: 0" };
    assert.ok(isTsOnlyU(u(5, { ...base, ts: 123 }), [row(5, base)]), "op adds ts → exempt");
    assert.ok(isTsOnlyU(u(5, base), [row(5, { ...base, ts: 123 })]), "prev carries ts, op drops it → still ts-only");
    assert.ok(isTsOnlyU(u(5, { ...base, ts: 200 }), [row(5, { ...base, ts: 100 })]), "a ts VALUE change is still a ts-only difference");
    assert.ok(!isTsOnlyU(u(5, { ...base, text: "OTHER", ts: 123 }), [row(5, base)]), "content drift + ts → NOT exempt");
    assert.ok(!isTsOnlyU(u(5, { ...base, ts: 123 }), [row(5, { ...base, text: "OTHER" })]), "content drift, no ts → NOT exempt");
    assert.ok(!isTsOnlyU(u(5, { ...base, id: "r6", ts: 123 }), [row(5, base)]), "id drift → NOT exempt (identity is content)");
    assert.ok(
        !isTsOnlyU(u(5, { ...base, ts: 123 }), [row(5, { ...base, text: `<acp dir="req" tokens="177" type="text">m00005</acp>\n` + base.text })]),
        "tag-layer difference → isTagOnlyU's jurisdiction, NOT ts-only (narrow exemption)",
    );
    assert.ok(!isTsOnlyU(u(5, { ...base, ts: 1 }), [badRow(5, "{not json")]), "unparseable prev → NOT exempt (corrupt resends still fault)");
    assert.ok(!isTsOnlyU(u(5, "{not json"), [row(5, base)]), "unparseable op → NOT exempt");
    assert.ok(!isTsOnlyU(u(5, [1, 2] as never), [row(5, base)]), "array op bytes → NOT exempt");
    assert.ok(!isTsOnlyU(u(5, 42 as never), [row(5, base)]), "non-object op bytes → NOT exempt");
    assert.ok(!isTsOnlyU(u(6, { ...base, ts: 1 }), [row(5, base)]), "prev row missing → NOT exempt");
    assert.ok(!isTsOnlyU({ type: "D", rid: 5 } as never, [row(5, base)]), "non-U op → NOT exempt");
});

test("#9570-B: a ts-only fold U is dropped — the ledger stays ts-less and repeated folds stay silent (the permanent-500 loop)", () => {
    const st = openStore();
    const sid = "s-9570-ts-loop";
    // Capture-row shape: booked record-at-generation, NO ts in the ledger
    // bytes (the kernel's tsStamps and the ledger clock never meet, #9332).
    turn(st, sid, [SRC("r1", "q1 " + "A".repeat(400)), SRC("r2", "a1 " + "B".repeat(400), "assistant"), SRC("r3", "q2 " + "C".repeat(400))]);
    // The fold input = the ledger's own rows (egressOpLogSource rebuilds
    // exactly this shape), so the re-render carries the recorded tag layer.
    const foldSrc = st.egressStateView(sid).filter((r) => (r.rid ?? 0) >= 1).map((r) => {
        const parsed = JSON.parse(r.bytes) as { id: string; role: string; text: string };
        return SRC(parsed.id, parsed.text, parsed.role as "user" | "assistant");
    });
    assert.equal(foldSrc.length, 3, "three flow rows in the fold input");
    // A later turn presented r2 to the kernel → the stamp node minted a
    // first-observed ts → the re-render of r2 differs from the ledger bytes
    // by `ts` ALONE (the #9570 mechanism, byte-exact).
    const r2msg = foldSrc.find((m) => m.id === "r2")!;
    const tsOnlyDelta = { deletedIds: [], inserted: [], updated: [{ id: "r2", message: { ...r2msg, ts: 1_798_376_325_350 } as EgressSourceMsg }] };
    // The regression: on a5afdb942 (absence-retirement gone, no ts-only
    // drop) EACH of these calls threw EgressInvariantFaultError → 500, and
    // the ledger never stored a ts, so EVERY future fold re-hit the same U.
    recordEgressFoldDelta({ store: st, sessionId: sid, foldSrc, systemText: "SYS", nowMs: (now += 1_000), ...tsOnlyDelta });
    recordEgressFoldDelta({ store: st, sessionId: sid, foldSrc, systemText: "SYS", nowMs: (now += 1_000), ...tsOnlyDelta });
    // The ledger row is untouched — still no ts (the render path re-attaches
    // it from tsStamps; the ledger never needs to store it).
    const view = st.egressStateView(sid);
    const r2row = view.find((r) => r.rid === 2)!;
    assert.ok(r2row !== undefined, "r2 survived both folds (no D, no U written)");
    const r2bytes = JSON.parse(r2row.bytes) as { ts?: unknown };
    assert.equal(r2bytes.ts, undefined, "the ledger bytes carry NO ts — the ts-only U was dropped, not written");
});

test("#9570-C: control — content drift on a surviving row still faults the armed U-gate, atomically", () => {
    const st = openStore();
    const sid = "s-9570-drift";
    turn(st, sid, [SRC("r1", "q1 " + "A".repeat(400)), SRC("r2", "a1 " + "B".repeat(400), "assistant")]);
    const foldSrc = st.egressStateView(sid).filter((r) => (r.rid ?? 0) >= 1).map((r) => {
        const parsed = JSON.parse(r.bytes) as { id: string; role: string; text: string };
        return SRC(parsed.id, parsed.text, parsed.role as "user" | "assistant");
    });
    const r2msg = foldSrc.find((m) => m.id === "r2")!;
    const before = st.egressStateView(sid).find((r) => r.rid === 2)!.bytes;
    assert.throws(
        () =>
            recordEgressFoldDelta({
                store: st,
                sessionId: sid,
                systemText: "SYS",
                nowMs: (now += 1_000),
                foldSrc,
                deletedIds: [],
                inserted: [],
                updated: [{ id: "r2", message: { ...r2msg, text: "TAMPERED", ts: 1_798_376_325_350 } as EgressSourceMsg }],
            }),
        EgressInvariantFaultError,
        "content drift is NOT a ts-only difference — the U-gate stays armed",
    );
    assert.equal(st.egressStateView(sid).find((r) => r.rid === 2)!.bytes, before, "the fault is atomic — nothing was written");
});

test("#9570-D: buildFoldDeltaOps rejects deletedIds absent from the fold source (a delta computed against a different view)", () => {
    const prev = [row(1, { id: "r1", role: "user", text: "one" }), row(2, { id: "r2", role: "assistant", text: "two" })];
    const foldSrc = [SRC("r1", "one"), SRC("r2", "two")];
    assert.throws(
        () => buildFoldDeltaOps({ sessionId: "s-9570-assert", prev, foldSrc, deletedIds: ["r9"], inserted: [], updated: [], ridHighWater: 2 }),
        (err: unknown) => err instanceof EgressIdentityFaultError && /absent from the fold source/.test((err as Error).message),
        "deletedIds outside the fold source = the delta was computed against a different view — loud, not a silent no-op",
    );
    // In-foldSrc declarations are accepted (the kernel's structural contract).
    const ops = buildFoldDeltaOps({ sessionId: "s-9570-assert", prev, foldSrc, deletedIds: ["r2"], inserted: [], updated: [], ridHighWater: 2 });
    assert.ok(ops.some((op) => op.type === "D" && op.start <= 2 && op.end >= 2), "a declared deletion still lands its D run");
});
