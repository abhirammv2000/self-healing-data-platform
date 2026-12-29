# One agent or several?

The diagnostic agent makes four model calls for every failed run: log analysis, classification, a decision about using the circuit breaker tool, and recovery planning. This page tests whether that is better than one call that does all of it.

**Answer: no.** One call was as accurate on these cases, 2.7 times faster and less than half the price.

## What was compared

| | Multi-agent | Single agent |
|---|---|---|
| Model calls | 4 | 1 |
| Circuit breaker state | A model call decides whether to look it up | The code always looks it up |
| Rules in the prompt | Split over the four prompts | The same rules, word for word where possible, in one prompt |
| What it writes | Classification and recovery plan | The same two outputs |

Both use Gemini 3.6 Flash at temperature 0 and run through the real nodes in `worker/app/agent/nodes.py`. `DIAGNOSTIC_AGENT_MODE=single` or `multi` picks the version when the worker runs.

There are 55 labelled failures: 30 from the original evaluation with their labels unchanged, and 25 new ones about the circuit breaker, the step attempt trail and the retrieved context. The new labels were written before any model saw the cases. The 3 original cases left out only simulate the log analysis agent failing, which a single agent does not have. Each case ran twice on each version, on December 28, 2026.

## Results

| | Multi-agent | Single agent |
|---|---|---|
| Right category | 96.4% | 96.4% |
| Right action | 87.3% | 85.5% |
| Both right | 85.5% | 83.6% |
| Same answer in both repeats | 53 of 55 cases | 53 of 55 cases |
| Failed diagnoses | 0 of 110 | 0 of 110 |
| Median time | 17.0 s | 6.4 s |
| 95th percentile time | 22.7 s | 10.9 s |
| Tokens in / out, thinking included | 2,796 / 2,676 | 1,378 / 1,153 |
| Cost of 1,000 diagnoses until the end of 2026 | $12.13 | $5.36 |
| Cost of 1,000 diagnoses from January 2027 | $24.26 | $10.71 |

The action difference is 1.8 points, with a 95% interval from 8.2 points worse to 4.5 points better for the single agent. The multi-agent version did better on 4 cases and the single agent on 2 (exact sign test, p = 0.69). So no difference was found, but 55 cases cannot rule out one of a few points.

## What each extra call added

- **Log analysis** exists to read the attempt trail. On the 14 cases written to test that, the single agent chose the right action every time, and the four calls 93% of the time.
- **The tool decision** asked for the breaker state for every network and quota failure (62 of 62) and for none of the others (48 of 48). That is one `if` in code. It cost a model call and 2 seconds per diagnosis.
- **Classification** on its own was exactly as accurate as classification inside the single call.

## Where they differ

- A daily quota that resets at midnight: the four calls paused the schedule, which is right. The single agent chose `retry_with_backoff`, which would keep failing until midnight.
- An empty CSV file: the single agent escalated, which is right. The four calls chose `schema_evolution`, passing on "schema" from the classification step.

Six cases were wrong in every run of both versions. Four of them are `schema_evolution` where a person should look at the data. The prompts say when that action is allowed but not when it is wrong, so the fix is a better rule and not another agent.

## What this does not show

- The retrieved context comes from the case, not from pgvector. The two versions search with slightly different text in production, and that difference is not tested.
- The cases are written by hand. They are not failures from a production system.
- Service outages are left out. A call the service refuses stops the run and is not scored. Four calls have four chances to hit one.

## When several agents would make sense here

If the steps needed different models, different permissions or different data, or if one input grew too long for a single prompt. None of that is true today: the four calls use the same model, read the same run and work in a fixed order.

## Run it again

```bash
python -m eval.agent_comparison run --provider gemini --repeats 2 --max-usd 5
python -m eval.agent_comparison report eval/results/comparison/gemini_gemini-3.6-flash.jsonl
```

The first command costs money, about $2 before 2027 and $4 after. Every answer from the run above is in the file the second command reads.
