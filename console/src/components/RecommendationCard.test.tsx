import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, api } from "../api";
import type { Recommendation } from "../types";
import { RecommendationCard } from "./RecommendationCard";

const creds = { tenantId: 1, apiKey: "test-key" };
const rec: Recommendation = {
  id: 7,
  tenant_id: 1,
  pipeline_id: 3,
  run_id: 42,
  failure_classification: "transient",
  recommended_action: "retry",
  explanation: "The source timed out once.",
  status: "pending",
  created_at: "2026-12-18T10:00:00",
  updated_at: null,
};

describe("RecommendationCard", () => {
  beforeEach(() => vi.restoreAllMocks());

  it("applies the recommendation and reports what the server did", async () => {
    const decide = vi.spyOn(api, "decide").mockResolvedValue({ ...rec, status: "applied", applied_effect: "started run 43" });
    const onDecided = vi.fn();
    render(<RecommendationCard creds={creds} rec={rec} pipelineName="orders" run={undefined} onDecided={onDecided} />);

    expect(screen.getByText(/starts a new run/)).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Apply" }));

    expect(decide).toHaveBeenCalledWith(creds, 7, "applied");
    expect(onDecided).toHaveBeenCalledWith("Recommendation 7 applied: started run 43.");
  });

  it("tells the user when someone else already decided", async () => {
    vi.spyOn(api, "decide").mockRejectedValue(new ApiError(400, "this recommendation is already applied"));
    const onDecided = vi.fn();
    render(<RecommendationCard creds={creds} rec={rec} pipelineName="orders" run={undefined} onDecided={onDecided} />);

    await userEvent.click(screen.getByRole("button", { name: "Dismiss" }));

    expect(onDecided).toHaveBeenCalledWith("Recommendation 7 was not changed: this recommendation is already applied.");
  });

  it("keeps the card and shows the error when the request fails", async () => {
    vi.spyOn(api, "decide").mockRejectedValue(new ApiError(500, "Database error while updating agent recommendation."));
    const onDecided = vi.fn();
    render(<RecommendationCard creds={creds} rec={rec} pipelineName="orders" run={undefined} onDecided={onDecided} />);

    await userEvent.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDecided).not.toHaveBeenCalled();
    expect(screen.getByRole("alert")).toHaveTextContent("Database error");
    expect(screen.getByRole("button", { name: "Apply" })).toBeEnabled();
  });
});
