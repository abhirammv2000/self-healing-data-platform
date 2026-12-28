import json
from langgraph.graph import StateGraph, END
from langgraph.checkpoint.memory import MemorySaver
from sqlalchemy.exc import SQLAlchemyError
from shared.config import DIAGNOSTIC_AGENT_MODE
from shared.db import async_session
from shared.observability import get_logger, get_tracer
from shared import metrics
from control_plane.app.models.agent_recommendations import AgentRecommendation
from worker.app.agent.state import DiagnosticState
from worker.app.agent.nodes import (log_analysis_node,classification_node,recovery_planning_node,single_agent_node,)
from worker.app.agent.retrieval_node import retrieval_node
import asyncio
from worker.app.agent.index_incident import index_incident

log=get_logger(__name__)
tracer=get_tracer(__name__)

# ============================================================================
# Graph construction happens ONCE at module load. Compiled graphs are
# stateless across invocations (state lives in the checkpointer and in the
# per-invoke initial state dict), so reusing the same compiled graph for every
# failed run is safe and avoids graph construction overhead on every call.
# ============================================================================

def _build_graph():
    """Wire the four diagnostic nodes into a linear LangGraph.

    Topology: log_analysis -> classification -> retrieval -> recovery_planning -> END
    No conditional edges, no cycles. Conditional branching (low-confidence
    skip-to-escalate, anomaly warning mode, etc.) is earned later, once we have
    concrete reasons for it.

    retrieval is a deterministic (non-LLM) node that pulls runbook and past-incident
    context from pgvector for the recovery_planning node to ground its recommendation in.
    """
    graph=StateGraph(DiagnosticState)

    #register each node as a named graph node. Keep these names stable, they show up in logs and traces.
    graph.add_node("log_analysis", log_analysis_node)
    graph.add_node("classification", classification_node)
    graph.add_node("retrieval", retrieval_node)
    graph.add_node("recovery_planning", recovery_planning_node)

    #entry point: the graph starts here when invoked.
    graph.set_entry_point("log_analysis")

    #linear edges. Each node's output flows into the next node's state.
    graph.add_edge("log_analysis", "classification")
    graph.add_edge("classification", "retrieval")
    graph.add_edge("retrieval", "recovery_planning")
    graph.add_edge("recovery_planning", END)

    #MemorySaver: in-process checkpointing, lost on restart. Fine for MVP since
    #diagnostic runs complete in a few seconds with no human-in-the-loop pauses.
    #Swapping to PostgresSaver later is a one-line change if we need durable checkpointing.
    return graph.compile(checkpointer=MemorySaver())


def _build_single_agent_graph():
    """The single-agent version: retrieval, then one call. It fills the same state fields as the graph above.

    See docs/SINGLE_VS_MULTI_AGENT.md for how the two compare.
    """
    graph=StateGraph(DiagnosticState)
    graph.add_node("retrieval", retrieval_node)
    graph.add_node("single_agent", single_agent_node)
    graph.set_entry_point("retrieval")
    graph.add_edge("retrieval", "single_agent")
    graph.add_edge("single_agent", END)
    return graph.compile(checkpointer=MemorySaver())


_compiled_graph=_build_single_agent_graph() if DIAGNOSTIC_AGENT_MODE=="single" else _build_graph()


# ============================================================================
# Public entry point. The executor imports and awaits this from its finally
# block. The whole function is defensive: it catches its own errors and returns
# None on any failure, so it can never break the executor.
# ============================================================================

async def run_diagnostic_agent(run_context: dict) -> int | None:
    """Diagnose a failed pipeline run via the multi-agent graph and persist a recommendation.

    Called by the executor in the finally block, AFTER the run has been marked as failed
    and observability has been recorded, BEFORE the webhook is dispatched. The returned
    recommendation_id (or None) is used by the webhook payload's recommendations_url.

    The graph runs four nodes in sequence:
        log_analysis -> classification -> retrieval -> recovery_planning

    Each LLM node has graceful degradation (returns a sentinel on failure), so by the time
    the graph completes, classification and recovery_plan are always populated, either with
    outputs or sentinels. So we almost always write a recommendation, even when the agent is
    partially degraded (sentinels lean toward 'escalate' to kick degraded cases to humans).

    The only paths that return None (no recommendation written):
        1. run_context is not from a failed run (caller passed in a successful run by mistake)
        2. run_context fails to serialize to JSON (extremely unlikely, defensive only)
        3. The graph itself crashes (e.g. a langgraph internal error, not a node failure)
        4. The recommendation persistence to DB fails

    Returns the new AgentRecommendation.id on success, or None on the above failure modes.
    """

    #defensive: only run for failed runs. Lets the executor call us unconditionally
    #in its finally block without needing to inspect run_status itself.
    if run_context.get("run_status")!="failed":
        return None

    run_id=run_context.get("run_id")
    pipeline_id=run_context.get("pipeline_id")
    tenant_id=run_context.get("tenant_id")
    error_type=run_context.get("error_type","Unknown")
    error_message=run_context.get("error_message","No error message available")

    #serialize run_context once at the boundary. All three nodes read the same JSON
    #from state, no point re-running json.dumps three times. default=str handles
    #datetime objects; without it json.dumps would throw on the first datetime.
    try:
        run_context_json=json.dumps(run_context,indent=2,default=str)
    except Exception as e:
        log.error("agent_run_context_serialize_failed", run_id=run_id, error=str(e))
        return None

    #build the initial state for the graph. Output fields start as None; each
    #node writes its slot, and LangGraph merges those writes into the running state.
    initial_state: DiagnosticState={
        "run_id": run_id,
        "pipeline_id": pipeline_id,
        "tenant_id": tenant_id,
        "error_type": error_type,
        "error_message": error_message,
        "run_context_json": run_context_json,
        "log_analysis": None,
        "classification": None,
        "retrieved_context": [],
        "recovery_plan": None,
    }

    #the checkpointer needs a thread_id to associate state checkpoints with a logical
    #conversation/run. str(run_id) is unique per diagnostic, and lets us look up a
    #checkpoint by run_id if we ever want to resume one post-MVP.
    config={"configurable": {"thread_id": str(run_id)}}

    #invoke the graph. We catch broad Exception here because the agent is best-effort.
    #Individual node failures are already absorbed by their own try/except + sentinels, so
    #reaching this catch means something structural broke (langgraph internals, our wiring, etc.).
    try:
        with tracer.start_as_current_span("diagnostic_agent_graph", attributes={"run_id": run_id}):
            final_state=await _compiled_graph.ainvoke(initial_state,config=config)
    except Exception as e:
        log.error("agent_graph_invocation_failed", run_id=run_id, error=str(e))
        return None

    #with graceful degradation, all three outputs should always be populated by now.
    #still defend against the graph somehow returning without recovery_plan or classification
    #populated. Better to return None than write a half-filled recommendation row to the DB.
    classification=final_state.get("classification")
    recovery_plan=final_state.get("recovery_plan")
    if classification is None or recovery_plan is None:
        log.error("agent_graph_missing_outputs", run_id=run_id)
        return None

    metrics.diagnostic_agent_classifications_total.labels(classification=classification.failure_classification).inc()
    metrics.diagnostic_agent_recommendations_total.labels(action=recovery_plan.recommended_action).inc()

    #persist the recommendation in a fresh session, same pattern as the webhook dispatcher.
    #The agent shouldn't inherit the executor's session state. We use recovery_plan.explanation
    #directly, trusting the recovery planning node to weave the upstream reasoning into clean
    #prose instead of mechanically concatenating fields from all three nodes.
    async with async_session() as session:
        try:
            recommendation=AgentRecommendation(
                tenant_id=tenant_id,
                pipeline_id=pipeline_id,
                run_id=run_id,
                failure_classification=classification.failure_classification,
                recommended_action=recovery_plan.recommended_action,
                explanation=recovery_plan.explanation,
                #status defaults to "pending" on the model; the tenant decides what to do
                #with the recommendation (apply it, dismiss it). The agent never auto-sets
                #status beyond pending, even when it recommends 'escalate'.
            )
            session.add(recommendation)
            await session.commit()
            await session.refresh(recommendation)

            #fire-and-forget incident indexing, same pattern as the webhook dispatcher in the executor.
            #Indexing happens in the background; the agent returns the recommendation_id immediately
            #so the executor's webhook payload can use it. A failure here is logged but doesn't
            #affect this run's response.
            asyncio.create_task(index_incident(run_context=run_context,recommendation_id=recommendation.id,failure_classification=classification.failure_classification,
                                               recommended_action=recovery_plan.recommended_action,explanation=recovery_plan.explanation))

            #structlog's JSONRenderer writes UTF-8 bytes to a stream reconfigured for UTF-8 in
            #worker/app/main.py, instead of depending on the console's default codepage the way
            #a bare print() did. That avoids the UnicodeEncodeError this line used to hit.
            log.info("agent_recommendation_written", run_id=run_id, recommendation_id=recommendation.id,
                     classification=classification.failure_classification, recommended_action=recovery_plan.recommended_action)
            return recommendation.id

        except SQLAlchemyError as e:
            await session.rollback()
            log.error("agent_recommendation_persist_failed", run_id=run_id, error=str(e))
            return None