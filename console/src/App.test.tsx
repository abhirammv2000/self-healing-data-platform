import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";
import { ApiError, api } from "./api";

describe("App", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
    sessionStorage.clear();
  });

  it("goes back to the sign-in form when the key is refused", async () => {
    const refused = new ApiError(401, "Invalid or revoked API key");
    vi.spyOn(api, "pipelines").mockRejectedValue(refused);
    vi.spyOn(api, "runs").mockRejectedValue(refused);
    vi.spyOn(api, "recommendations").mockRejectedValue(refused);
    vi.spyOn(api, "breakers").mockRejectedValue(refused);
    render(<App />);

    await userEvent.type(screen.getByLabelText("Tenant id"), "1");
    await userEvent.type(screen.getByLabelText("API key"), "wrong");
    await userEvent.click(screen.getByRole("button", { name: "Connect" }));

    expect(await screen.findByRole("alert")).toHaveTextContent("Invalid or revoked API key");
    expect(sessionStorage.length).toBe(0);
  });

  it("lists pending recommendations first and hides decided ones from that list", async () => {
    sessionStorage.setItem("shdp-console-credentials", JSON.stringify({ tenantId: 1, apiKey: "k" }));
    vi.spyOn(api, "pipelines").mockResolvedValue([
      { id: 3, tenant_id: 1, name: "orders", description: null, created_at: "2026-12-18T09:00:00", is_active: true, callback_url: null },
    ]);
    vi.spyOn(api, "runs").mockResolvedValue([]);
    vi.spyOn(api, "breakers").mockResolvedValue([]);
    const base = { tenant_id: 1, pipeline_id: 3, failure_classification: "transient", explanation: "x", created_at: "2026-12-18T10:00:00", updated_at: null };
    vi.spyOn(api, "recommendations").mockResolvedValue([
      { ...base, id: 1, run_id: 10, recommended_action: "retry", status: "pending" },
      { ...base, id: 2, run_id: 11, recommended_action: "escalate", status: "dismissed", updated_at: "2026-12-18T11:00:00" },
    ]);
    render(<App />);

    expect(await screen.findByText("Needs a decision (1)")).toBeInTheDocument();
    expect(screen.getAllByRole("button", { name: "Apply" })).toHaveLength(1);
    expect(screen.getByText("Decided")).toBeInTheDocument();
  });
});
