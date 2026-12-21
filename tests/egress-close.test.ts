import { describe, expect, it } from "vitest";

import { ClosedSignal, Egress } from "../src/session/egress";
import type { EgressHost, EgressWriter } from "../src/session/egress";

function egressHarness(writer: EgressWriter): { egress: Egress; clearCount: () => number } {
  let connected = true;
  let clears = 0;
  const host: EgressHost = {
    isConnected: () => connected,
    markDisconnected: () => {
      connected = false;
    },
    clearPending: () => {
      clears += 1;
    },
  };
  return {
    egress: new Egress(writer, host, new ClosedSignal()),
    clearCount: () => clears,
  };
}

describe("Egress close completion", () => {
  it("resolves only after the writer finishes ending", async () => {
    const finishEnd: Array<() => void> = [];
    const writer: EgressWriter = {
      write: () => true,
      end: (cb) => {
        if (cb) finishEnd.push(cb);
      },
    };
    const { egress } = egressHarness(writer);

    let settled = false;
    const closed = egress.close().then(() => {
      settled = true;
    });
    await Promise.resolve();
    expect(settled).toBe(false);

    finishEnd[0]?.();
    await closed;
    expect(settled).toBe(true);
  });

  it("shares one completion with repeated close calls", async () => {
    let endCalls = 0;
    const finishEnd: Array<() => void> = [];
    const writer: EgressWriter = {
      write: () => true,
      end: (cb) => {
        endCalls += 1;
        if (cb) finishEnd.push(cb);
      },
    };
    const { egress } = egressHarness(writer);

    const first = egress.close();
    const second = egress.close();
    expect(second).toBe(first);
    expect(endCalls).toBe(1);

    finishEnd[0]?.();
    await Promise.all([first, second]);
  });

  it("settles a pending close on write failure without ending the writer", async () => {
    const writeCallbacks: Array<(err?: Error | null) => void> = [];
    let endCalls = 0;
    const writer: EgressWriter = {
      write: (_chunk, cb) => {
        if (cb) writeCallbacks.push(cb);
        return true;
      },
      end: () => {
        endCalls += 1;
      },
    };
    const { egress, clearCount } = egressHarness(writer);

    egress.sendFaf(new Uint8Array([1]));
    const closed = egress.close();
    writeCallbacks[0]?.(new Error("synthetic write failure"));

    await closed;
    expect(clearCount()).toBe(1);
    expect(endCalls).toBe(0);
  });
});
