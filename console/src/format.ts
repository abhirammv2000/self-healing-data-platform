// The control plane stores times without a time zone, so show them as they are instead of
// converting them and getting the zone wrong.
export function formatTime(value: string | null): string {
  if (!value) return "";
  return value.replace("T", " ").slice(0, 19);
}

export function duration(start: string | null, end: string | null): string {
  if (!start || !end) return "";
  // the API sends microseconds; Date.parse is only specified for milliseconds
  const seconds = Math.round((Date.parse(end.slice(0, 23)) - Date.parse(start.slice(0, 23))) / 1000);
  if (Number.isNaN(seconds) || seconds < 0) return "";
  return seconds < 60 ? `${seconds}s` : `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
}

// What pressing Apply does for each action, from _apply_recommendation in
// control_plane/app/services/agent_recommendations.py
export function applyMeaning(action: string): string {
  if (action === "retry" || action === "retry_with_backoff") return "Apply starts a new run of this pipeline.";
  if (action === "pause_schedule") return "Apply pauses this pipeline's schedule.";
  return "Apply only records your decision. This action is not done automatically, so you do the work.";
}
