import type { AgentSessionRecord } from '../../../shared/agent-session/lifecycle/agent-session-record'
import { buildAgentSessionContinuationPrompt } from '../../../shared/agent-session/conversation-context/agent-session-continuation'
import { agentJournalSubmissionKey } from '../../../shared/agent-session/journal/agent-session-journal-item-key'
import {
  AGENT_JOURNAL_THREAD_SCOPE,
  type AgentJournalPlainStatusItem
} from '../../../shared/agent-session/journal/agent-session-journal-types'
import { refusedBeforeWrite } from '../../../shared/agent-session/lifecycle/stopping/agent-session-stopped-history'
import type { AgentSessionJournal } from '../agent-session-journal/journal-store'
import { writeContinuationContext } from './recovery/structured-agent-session-continuation-context'

export function replacementOwingCatchUp(record: AgentSessionRecord | null | undefined) {
  const chain = record?.providerHandleChain
  const head = chain?.at(-1)
  if (head?.handle.agent !== 'antigravity' || head.handle.transport !== 'acp') {
    return undefined
  }
  // A retry after restart can add a resume link before the first message reaches the replacement.
  const created = chain?.findLast(({ origin }) => origin !== 'resumed')
  return created?.origin === 'created' &&
    (created.replaces?.reason === 'backend-changed' || created.replaces?.reason === 'poisoned')
    ? created
    : undefined
}

type CatchUp = { clientMessageId: string; text: string | null; failedAttempts?: number }

const MAX_CATCH_UP_BYTES = 16 * 1024 * 1024
const MAX_CATCH_UP_FAILURES = 3
const MAX_TRACKED_FAILED_LINKS = 1024
// Fallback cap when even receipt reads throw on a permanently broken reader.
const inMemoryFailedAttempts = new Map<string, number>()

function failureKey(sessionId: string, clientMessageId: string): string {
  return `${sessionId}:${clientMessageId}`
}

function recordFailedAttempt(key: string, attempts: number): void {
  if (inMemoryFailedAttempts.size >= MAX_TRACKED_FAILED_LINKS && !inMemoryFailedAttempts.has(key)) {
    const oldest = inMemoryFailedAttempts.keys().next().value
    if (oldest !== undefined) {
      inMemoryFailedAttempts.delete(oldest)
    }
  }
  inMemoryFailedAttempts.set(key, attempts)
}

export async function readReplacementCatchUp(
  journal: Pick<AgentSessionJournal, 'reads' | 'stateDirectory'>,
  input: {
    sessionId: string
    wslDistro: string | null
    linkId: string
    beforeFence: number
    submissionId: string
    signal?: AbortSignal
  }
): Promise<CatchUp | null> {
  if (input.signal?.aborted) {
    return null
  }
  const clientMessageId = `history-catch-up:${input.linkId}`
  const key = failureKey(input.sessionId, clientMessageId)
  let priorFailedAttempts = inMemoryFailedAttempts.get(key) ?? 0
  if (priorFailedAttempts >= MAX_CATCH_UP_FAILURES) {
    return null
  }
  try {
    const receipt = await journal.reads.itemBody(agentJournalSubmissionKey(clientMessageId))
    if (input.signal?.aborted) {
      return null
    }
    if (receipt?.kind === 'status') {
      if ('readWith' in receipt && typeof receipt.readWith === 'string') {
        const previous = await journal.reads.submission(receipt.readWith)
        if (input.signal?.aborted) {
          return null
        }
        if (!previous || !refusedBeforeWrite(previous)) {
          inMemoryFailedAttempts.delete(key)
          return null
        }
      } else if (
        'failedAttempts' in receipt &&
        typeof receipt.failedAttempts === 'number' &&
        Number.isFinite(receipt.failedAttempts)
      ) {
        priorFailedAttempts = Math.max(priorFailedAttempts, Math.floor(receipt.failedAttempts))
        if (priorFailedAttempts >= MAX_CATCH_UP_FAILURES) {
          recordFailedAttempt(key, priorFailedAttempts)
          return null
        }
      }
    }
    const context = await journal.reads.continuationContext(
      {
        beforeFence: input.beforeFence,
        excludeSubmission: input.submissionId,
        maxReplyBytes: MAX_CATCH_UP_BYTES
      },
      input.signal
    )
    if (input.signal?.aborted) {
      return null
    }
    const snapshot = await writeContinuationContext({
      context,
      journal,
      sessionId: input.sessionId,
      wslDistro: input.wslDistro,
      allowExcerpt: true,
      maxSnapshotBytes: MAX_CATCH_UP_BYTES,
      signal: input.signal
    })
    if (snapshot.status !== 'current') {
      return null
    }
    return {
      clientMessageId,
      text: buildAgentSessionContinuationPrompt(
        {
          capturedText: snapshot.capturedText ?? '',
          transcriptPath: snapshot.transcriptPath,
          ...(snapshot.truncated ? { transcriptTruncated: true } : {}),
          sourceAgent: null,
          sourceKind: 'chat'
        },
        'focused',
        true
      )
    }
  } catch {
    return input.signal?.aborted
      ? null
      : { clientMessageId, text: null, failedAttempts: priorFailedAttempts + 1 }
  }
}

export async function markReplacementCaughtUp(
  journal: Pick<AgentSessionJournal, 'appendItem'>,
  catchUp: CatchUp,
  readWith: string,
  fence: number,
  sessionId?: string
): Promise<void> {
  if (catchUp.failedAttempts !== undefined) {
    if (sessionId) {
      recordFailedAttempt(failureKey(sessionId, catchUp.clientMessageId), catchUp.failedAttempts)
    }
    const body: AgentJournalPlainStatusItem & { failedAttempts: number } = {
      kind: 'status',
      text: '',
      presentation: 'history-catch-up',
      failedAttempts: catchUp.failedAttempts
    }
    await journal.appendItem({ provider: 'orca', clientMessageId: catchUp.clientMessageId }, body, {
      fence,
      turnScope: AGENT_JOURNAL_THREAD_SCOPE
    })
    return
  }
  if (sessionId) {
    inMemoryFailedAttempts.delete(failureKey(sessionId, catchUp.clientMessageId))
  }
  const body: AgentJournalPlainStatusItem & { readWith: string } = {
    kind: 'status',
    text: '',
    presentation: 'history-catch-up',
    readWith
  }
  await journal.appendItem({ provider: 'orca', clientMessageId: catchUp.clientMessageId }, body, {
    fence,
    turnScope: AGENT_JOURNAL_THREAD_SCOPE
  })
}
