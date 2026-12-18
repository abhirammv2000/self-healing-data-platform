import { describe, expect, it } from "vitest";
import { applyMeaning, duration, formatTime } from "./format";

describe("format", () => {
  it("shows server times as they are, without converting the zone", () => {
    expect(formatTime("2026-12-18T14:03:22.123456")).toBe("2026-12-18 14:03:22");
    expect(formatTime(null)).toBe("");
  });

  it("measures a run with microsecond timestamps", () => {
    expect(duration("2026-12-18T14:03:22.123456", "2026-12-18T14:04:30.999999")).toBe("1m 9s");
    expect(duration("2026-12-18T14:03:22", null)).toBe("");
  });

  it("says what Apply does for each action", () => {
    expect(applyMeaning("retry")).toMatch(/starts a new run/);
    expect(applyMeaning("retry_with_backoff")).toMatch(/starts a new run/);
    expect(applyMeaning("pause_schedule")).toMatch(/pauses/);
    expect(applyMeaning("schema_evolution")).toMatch(/only records/);
  });
});
