import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { formatOrcaSessionAddress } from '../../../../../shared/agent-session/identity/orca-session-address'
import { testOrcaSessionId } from '../../../../../shared/agent-session/identity/orca-session-address-test-fixture'
import { refuseUnclassified } from '../../../../../shared/agent-session/failures/agent-session-wire-refusals'
import { orchestrationMailNotice } from '../../../../../shared/agent-session/journal/agent-session-message-source'
import { setStructuredAgentSessionHost } from '../../../../native-chat/agent-session-wire/host/structured-agent-session-registry'
import {
  HOST_TEST_NOW,
  HOST_TEST_SESSION
} from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-host-test-data.test-fixture'
import {
  createQueuedMessageTestRig,
  type QueuedMessageTestRig
} from '../../../../native-chat/agent-session-wire/host/testing/structured-agent-session-queued-message-rig.test-fixture'
import { AGENT_SESSION_NOT_ATTACHED } from '../../../../native-chat/agent-session-wire/operations/structured-agent-session-mutation-refusals'
import { OrcaRuntimeService } from '../../../orca-runtime'
import { OrchestrationDb } from '../../db/orchestration-db'
import type { DispatchContextRow } from '../../db/orchestration-records'
import { createRootDispatch } from '../../db/root-dispatch-test-fixture'
import { sendWorkerReport, stopReportId } from '../../workers/turn-stops/worker-turn-stop-report'
import { reportChatWorkerClosedByUser } from '../../workers/turn-stops/chat-worker-provider-death'
import { observeWorker } from '../../workers/turn-stops/worker-presence-report'

const WORKER = testOrcaSessionId('a5adbf3e-1505-4230-9cf7-453cde2d626a')
const WORKER_ADDRESS = formatOrcaSessionAddress(WORKER)

class Runtime extends OrcaRuntimeService {
  report(db: OrchestrationDb, dispatch: DispatchContextRow): void {
    sendWorkerReport(
      db,
      { kind: 'local', dispatch },
      { reason: 'exited', from: WORKER_ADDRESS, lastOutput: undefined },
      stopReportId(dispatch.id, 'exit'),
      this.workerTurnStopReportDeps
    )
  }

  closeWorker(): void {
    reportChatWorkerClosedByUser(
      { sessionId: WORKER, fence: 1 },
      this.getRuntimeId(),
      this.workerTurnStopReportDeps
    )
  }

  reportPairedExit(db: OrchestrationDb, dispatchId: string): void {
    observeWorker(
      db,
      { kind: 'remote', attachment: { dispatch_id: dispatchId, task_id: 'task_paired' } },
      {
        presence: 'gone',
        legacyStopKey: 'gone',
        fence: 'paired-worker-incarnation',
        gone: { from: 'term_paired', reason: 'exited', lastOutput: undefined }
      },
      this.workerTurnStopReportDeps
    )
  }

  stopMail(): void {
    this.mailPointerRepointScheduler.clear()
    this.stopRestoredMailRedrive()
  }

  redeliver(mailbox: string): Promise<void> {
    return new Promise((resolve) => {
      this.orchestrationStructuredMailboxPointerDelivery.deliverForHandle(
        mailbox,
        undefined,
        resolve
      )
    })
  }
}

let db: OrchestrationDb
let runtime: Runtime
let rig: QueuedMessageTestRig
let dbPath: string
let directory: string
let dispatch: DispatchContextRow
let mailbox: string

beforeEach(async () => {
  vi.spyOn(Date, 'now').mockReturnValue(HOST_TEST_NOW)
  directory = await mkdtemp(join(tmpdir(), 'orca-escalation-redrive-'))
  dbPath = join(directory, 'orchestration.sqlite')
  db = new OrchestrationDb(dbPath)
  rig = await createQueuedMessageTestRig({ restartable: true })
  setStructuredAgentSessionHost(rig.host)
  await rig.store.setSessionTabVisibility(HOST_TEST_SESSION, true)
  runtime = new Runtime()
  runtime.setOrchestrationDb(db)
  const run = db.createRun({
    objective: 'Coordinate an idle chat',
    coordinatorHandle: null,
    coordinatorPaneKey: null,
    coordinatorOrcaSessionId: testOrcaSessionId(HOST_TEST_SESSION)
  })
  const coordinator = testOrcaSessionId(HOST_TEST_SESSION)
  const lead = db.createTask({ spec: 'Coordinate the worker', runId: run.id })
  const creator = createRootDispatch(db, lead.id, formatOrcaSessionAddress(coordinator))
  const task = db.createTask({ spec: 'Check worker exit', runId: run.id })
  dispatch = db.createDispatchContext({
    taskId: task.id,
    assigneeHandle: WORKER_ADDRESS,
    creator: { kind: 'session', orcaSessionId: coordinator },
    maxDepth: 10
  })
  mailbox = `dispatch:${creator.id}`
})

afterEach(async () => {
  runtime?.stopMail()
  setStructuredAgentSessionHost(null)
  await rig?.dispose()
  db?.close()
  await rm(directory, { recursive: true })
  vi.restoreAllMocks()
})

async function expectOneWake(): Promise<void> {
  await vi.waitFor(
    () => {
      expect(rig.dispatch.mock.calls).toHaveLength(1)
    },
    { timeout: 6_000 }
  )
  const [escalation] = db.getAllMessages(mailbox)
  expect(db.getAllMessages(mailbox).map(({ type }) => type)).toEqual(['escalation'])
  const notice = orchestrationMailNotice(rig.dispatch.mock.calls[0]?.[0].body.from)
  expect(notice?.messages.map(({ messageId }) => messageId)).toEqual([escalation?.id])
  await runtime.redeliver(mailbox)
  expect(rig.dispatch.mock.calls).toHaveLength(1)
}

it('wakes the coordinator after the closed worker’s replacement insert fails', async () => {
  vi.spyOn(db, 'insertMessage').mockImplementationOnce(() => {
    throw new Error('transient insert error')
  })
  runtime.closeWorker()
  expect(db.getDispatchContextById(dispatch.id)?.status).toBe('failed')
  expect(db.getAllMessages(mailbox)).toHaveLength(0)
  await expectOneWake()
})

it('wakes the coordinator after notify throws following commit', async () => {
  vi.spyOn(runtime, 'notifyMessageArrived').mockImplementationOnce(() => {
    throw new Error('transient notification error')
  })
  runtime.report(db, dispatch)
  expect(db.getAllMessages(mailbox)).toHaveLength(1)
  await expectOneWake()
})

it.each([
  ['refused', refuseUnclassified('agent_session_operation_capacity', 'Try again shortly')],
  ['unattached', AGENT_SESSION_NOT_ATTACHED]
] as const)('retries an idle chat’s %s admission exactly once', async (_label, refusal) => {
  const send = vi.spyOn(rig.host, 'send').mockResolvedValueOnce({ ok: false, refusal })
  runtime.report(db, dispatch)
  await expectOneWake()
  expect(send).toHaveBeenCalledTimes(2)
})

it('recovers a pre-admission reservation across a database restart', async () => {
  vi.spyOn(rig.host, 'send')
    .mockRejectedValueOnce(new Error('lost before journal admission'))
    .mockResolvedValueOnce({ ok: false, refusal: AGENT_SESSION_NOT_ATTACHED })
  runtime.report(db, dispatch)
  await vi.waitFor(() => expect(db.getStructuredMailSends(mailbox)).toHaveLength(1))
  expect(rig.dispatch.mock.calls).toHaveLength(0)
  runtime.stopMail()
  db.close()
  db = new OrchestrationDb(dbPath)
  runtime = new Runtime()
  runtime.setOrchestrationDb(db)
  await expectOneWake()
})

it('retries the same closed-worker observation after SQLite rolls back the whole transaction', async () => {
  vi.spyOn(db, 'insertMessage').mockImplementationOnce(() => {
    db.db.exec('ROLLBACK')
    throw new Error('SQLite ended the transaction')
  })
  runtime.closeWorker()
  expect(db.getDispatchContextById(dispatch.id)?.status).toBe('dispatched')
  expect(db.getAllMessages(mailbox)).toHaveLength(0)
  await expectOneWake()
  expect(db.getDispatchContextById(dispatch.id)?.status).toBe('failed')
})

it('retries a paired worker’s exit when its relay queue can accept it again', async () => {
  const id = 'ctx_paired'
  db.createRemoteDispatchAttachment({
    runId: 'run_home',
    dispatchId: id,
    taskId: 'task_paired',
    homePeerFingerprint: 'home_peer',
    protocolVersion: 3,
    runtimeEpoch: 'worker_epoch',
    mutationReceipt: {
      callerFingerprint: 'home_peer',
      requestId: 'attach_paired',
      method: 'orchestration.federationAttachStart',
      payloadHash: 'attach_hash'
    }
  })
  db.recordRemoteAttachmentStage({ dispatchId: id, stage: 'input_accepted', state: 'ready' })
  vi.spyOn(db, 'enqueueFederationRelay').mockImplementationOnce(() => {
    throw new Error('relay queue temporarily full')
  })
  runtime.reportPairedExit(db, id)
  expect(db.listPendingFederationRelay(id, 'to_home')).toEqual([])
  await vi.waitFor(
    () => {
      expect(db.listPendingFederationRelay(id, 'to_home').map(({ kind }) => kind)).toEqual([
        'escalation'
      ])
    },
    { timeout: 4_000 }
  )
})
