# README Architecture Refresh Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Update repository documentation so README reflects the agreed canonical-centered architecture with current raw-to-canonical support and future direct-canonical cutover.

**Architecture:** Documentation will present one stable downstream architecture centered on canonical topics, with two ingress modes: current raw-to-canonical transformation and future producer-direct canonical publishing. README will stop implying that raw-to-canonical via ksqlDB is the only first-class path, and will clarify the role of raw input schemas and optional serializer support.

**Tech Stack:** Markdown docs, repository architecture docs, existing scripts and schema layout.

---

### Task 1: Audit current README and architecture docs

**Files:**
- Modify: `README.md`
- Reference: `docs/decisions-current.md`
- Reference: `docs/architecture-operating-principles.md`
- Reference: `docs/plans/2026-03-09-raw-to-canonical-and-direct-canonical-design.md`

**Step 1: Identify outdated statements in README**

Check for claims that:

- make ksqlDB the only canonical path
- describe raw topics as the permanent standard input
- omit producer-direct canonical as the target shape
- fail to explain raw schemas as validation references only

**Step 2: Write a README outline before editing**

Outline sections:

1. project purpose
2. architecture summary
3. current ingress mode
4. future ingress mode
5. canonical wire-format policy
6. key scripts
7. verification flows

**Step 3: Verify the outline matches current decisions**

Cross-check against:

- `docs/decisions-current.md`
- `docs/architecture-operating-principles.md`
- design doc written in this turn

**Step 4: Commit**

```bash
git add README.md docs/decisions-current.md docs/architecture-operating-principles.md docs/plans/2026-03-09-raw-to-canonical-and-direct-canonical-design.md docs/plans/2026-03-09-readme-architecture-refresh.md
git commit -m "docs: plan README architecture refresh"
```

### Task 2: Rewrite README architecture sections

**Files:**
- Modify: `README.md`

**Step 1: Replace the top-level architecture summary**

Rewrite the README intro and architecture summary to state:

- canonical topics are the stable internal contract
- downstream always consumes canonical
- raw-to-canonical is the current development/transitional ingress
- producer-direct canonical is the target ingress

**Step 2: Add an ingress modes section**

Document:

- current mode: plain JSON raw publish, transform, canonical publish
- future mode: direct canonical publish
- no downstream topology change during cutover

**Step 3: Add schema-role clarification**

Explain:

- raw JSON schema files are transformer validation references
- canonical format is one runtime choice per environment
- tests may evaluate both Avro and JSON Schema serializers

**Step 4: Remove or soften outdated ksql-first wording**

Ensure README does not imply:

- ksqlDB is mandatory forever
- raw topics are the permanent ingestion standard
- canonical Avro is already the irrevocable operational decision

**Step 5: Run a diff review**

Run:

```bash
git diff -- README.md
```

Expected:

- README centers on canonical architecture
- transitional and target flows are both visible
- wording is consistent with current decisions

**Step 6: Commit**

```bash
git add README.md
git commit -m "docs: refresh README architecture guidance"
```

### Task 3: Align supporting docs if README wording reveals conflicts

**Files:**
- Modify if needed: `docs/decisions-current.md`
- Modify if needed: `docs/architecture-operating-principles.md`

**Step 1: Review for wording drift**

Check whether README wording now conflicts with:

- canonical format policy
- raw input schema role
- current bridge/transformer positioning

**Step 2: Make minimal wording fixes**

Only adjust wording where it reduces ambiguity. Do not expand scope beyond consistency.

**Step 3: Review final diff**

Run:

```bash
git diff -- README.md docs/decisions-current.md docs/architecture-operating-principles.md
```

Expected:

- no contradictory statements remain across the three docs

**Step 4: Commit**

```bash
git add README.md docs/decisions-current.md docs/architecture-operating-principles.md
git commit -m "docs: align architecture wording across docs"
```

### Task 4: Verify documentation references and usability

**Files:**
- Modify if needed: `README.md`

**Step 1: Check referenced scripts and paths exist**

Run:

```bash
rg --files scripts schemas docs | sort
```

Expected:

- all README paths referenced in updated sections exist

**Step 2: Validate Markdown readability**

Manually inspect README for:

- short section order
- architecture clarity
- no obsolete terminology repeated

**Step 3: Final verification**

Run:

```bash
git diff --check
```

Expected:

- no whitespace or patch formatting errors

**Step 4: Commit**

```bash
git add README.md
git commit -m "docs: finalize README architecture refresh"
```
