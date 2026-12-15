# Security review findings

## Conditional feature operations disclose feature state before authorization

- **Severity:** Medium
- **Confidence:** 10/10
- **Affected flow:** Conditional feature operations such as single-feature `DELETE` and `PATCH`

`ConditionalOperation.createPipeline()` in `xyz-hub-service/src/main/java/com/here/xyz/hub/task/FeatureTask.java` runs `loadObjects`, `verifyResourceExists`, and `processConditionalOp` before `FeatureAuthorization.authorize`.

`FeatureTaskHandler.loadObjects()` fetches requested feature IDs from storage and populates the operation entries with the current feature state. For operations that require the resource to exist, `verifyResourceExists()` returns 404 if the feature is missing, before feature-level authorization runs. An existing feature can instead proceed to authorization and return 403 when the caller lacks the required write permission. This makes feature existence distinguishable by response status for authenticated callers who pass earlier authentication and space-resolution checks.

Conditional processing can also return a 409 before authorization; in cases where a supplied UUID does not match the loaded feature state, the conflict response may reveal the loaded UUID.

**Relevant code:**

- `xyz-hub-service/src/main/java/com/here/xyz/hub/task/FeatureTask.java` — conditional operation pipeline, around lines 653–671.
- `xyz-hub-service/src/main/java/com/here/xyz/hub/task/FeatureTaskHandler.java` — storage fetch and existence check, around lines 1495–1607.
- `xyz-hub-service/src/main/java/com/here/xyz/hub/task/ModifyOp.java` — conditional conflict handling, around lines 298–305.
- `xyz-hub-service/src/main/java/com/here/xyz/hub/auth/FeatureAuthorization.java` — write-right checks, around lines 85–104.

**Suggested mitigation:** Perform authorization that does not depend on feature state before loading or processing feature data. Avoid returning existence-dependent errors or state-derived conflict details until the caller is authorized for the operation.
