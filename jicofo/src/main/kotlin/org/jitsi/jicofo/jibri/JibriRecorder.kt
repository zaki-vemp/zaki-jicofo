/*
 * Jicofo, the Jitsi Conference Focus.
 *
 * Copyright @ 2015-Present 8x8, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.jitsi.jicofo.jibri

import org.apache.commons.lang3.StringUtils
import org.jitsi.jicofo.TaskPools
import org.jitsi.jicofo.conference.JitsiMeetConferenceImpl
import org.jitsi.jicofo.jibri.JibriConfig.Companion.config
import org.jitsi.jicofo.jibri.JibriSession.StartException
import org.jitsi.jicofo.jibri.JibriSession.StartException.AllBusy
import org.jitsi.jicofo.jibri.JibriSession.StartException.NotAvailable
import org.jitsi.utils.logging2.Logger
import org.jitsi.xmpp.extensions.jibri.JibriIq
import org.jitsi.xmpp.extensions.jibri.JibriIq.Action
import org.jitsi.xmpp.extensions.jibri.JibriIq.RecordingMode
import org.jitsi.xmpp.extensions.jibri.JibriIq.Status
import org.jitsi.xmpp.extensions.jibri.RecordingStatus
import org.jivesoftware.smack.packet.ExtensionElement
import org.jivesoftware.smack.packet.IQ
import org.jivesoftware.smack.packet.StanzaError
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import org.jitsi.jicofo.util.ErrorResponse.create as error

/**
 * Handles conference recording through Jibri.
 * Waits for updates from [JibriDetector] about recorder instance
 * availability and publishes that information in Jicofo's MUC presence.
 * Handles incoming Jibri IQs coming from conference moderator to
 * start/stop the recording.
 *
 * @author Pawel Domas
 * @author Sam Whited
 */
class JibriRecorder(
    conference: JitsiMeetConferenceImpl,
    jibriDetector: JibriDetector,
    parentLogger: Logger
) : BaseJibri(
    conference,
    parentLogger,
    jibriDetector
) {
    /**
     * The list of current recording sessions.
     */
    private val jibriSessionsList = CopyOnWriteArrayList<JibriSession>()

    fun shutdown() {
        jibriSessionsList.forEach {
            TaskPools.ioPool.submit { it.stop(null) }
        }
        jibriSessionsList.clear()
    }

    /**
     * Accepts only [JibriIq] without a SIP address.
     */
    override fun acceptType(packet: JibriIq): Boolean {
        // the packet cannot contain a SIP address (must be handled
        // by JibriSipGateway)
        return StringUtils.isBlank(packet.sipAddress)
    }

    /**
     * Returns the [JibriSession] for the given [JibriIq].
     */
    override fun getJibriSessionForMeetIq(iq: JibriIq): JibriSession? {
        val sessionId = iq.sessionId
        if (StringUtils.isNotBlank(sessionId)) {
            return jibriSessionsList.find { it.sessionId == sessionId }
        }
        
        // Compatibility for clients not sending sessionId (legacy)
        // If it is a STOP request and we have sessions, we assume it means "stop all" or "stop the recording".
        // We return the first session so BaseJibri proceeds to handleStopRequest.
        if (iq.action == Action.STOP && jibriSessionsList.isNotEmpty()) {
            return jibriSessionsList.first()
        }

        return null
    }

    /**
     * {@inheritDoc}
     */
    override val jibriSessions: List<JibriSession>
        get() = ArrayList(jibriSessionsList)

    override fun handleStopRequest(iq: JibriIq, session: JibriSession): IQ {
        if (StringUtils.isBlank(iq.sessionId)) {
            logger.info("Stopping all Jibri sessions")
            jibriSessionsList.forEach { it.stop(iq.from) }
        } else {
            session.stop(iq.from)
        }
        return IQ.createResultIQ(iq)
    }

    /**
     * Handles a request to start a jibri session coming from a client in the conference and returns the response to
     * be sent.
     */
    override fun handleStartRequest(iq: JibriIq): IQ {
        val streamIdIsEmpty = StringUtils.isBlank(iq.streamId)
        
        if (streamIdIsEmpty && iq.recordingMode != RecordingMode.FILE) {
             // Stream ID is mandatory unless we're recording to a file.
             return error(iq, StanzaError.Condition.bad_request, "Stream ID is empty or undefined")
        } else if (!streamIdIsEmpty && iq.recordingMode == RecordingMode.FILE) {
             // Stream ID should not be provided with requests to record to a file.
             return error(iq, StanzaError.Condition.bad_request, "Stream ID is provided for a FILE recording.")
        }

        val newMode = if (streamIdIsEmpty) RecordingMode.FILE else RecordingMode.STREAM

        // Check limits
        val currentRecordings = jibriSessionsList.count { it.getJibriType() == JibriSession.Type.RECORDING }
        val currentStreams = jibriSessionsList.count { it.getJibriType() == JibriSession.Type.LIVE_STREAMING }

        if (newMode == RecordingMode.FILE && currentRecordings >= 1) {
             return error(iq, StanzaError.Condition.resource_constraint, "Maximum number of recordings reached")
        }
        if (newMode == RecordingMode.STREAM && currentStreams >= 3) {
             return error(iq, StanzaError.Condition.resource_constraint, "Maximum number of live streams reached")
        }

        val sessionId = UUID.randomUUID().toString()
        try {
            val jibriSession = JibriSession(
                this,
                conference.roomName,
                iq.from,
                config.pendingTimeout.seconds,
                config.numRetries,
                jibriDetector,
                false, null, iq.displayName, iq.streamId, iq.youtubeBroadcastId, sessionId, iq.appData,
                logger
            )
            jibriSessionsList.add(jibriSession)
            jibriSession.start()
            logger.info("Started Jibri session")
            return JibriIq.createResult(iq, sessionId)
        } catch (exc: StartException) {
            when (exc) {
                is AllBusy -> {
                    logger.info("Failed to start a Jibri session, all Jibris were busy")
                    return error(iq, StanzaError.Condition.resource_constraint, "all Jibris are busy")
                }
                is NotAvailable -> {
                    logger.info("Failed to start a Jibri session, no Jibris available")
                    return error(iq, StanzaError.Condition.service_unavailable, "no Jibris available")
                }
                else -> {
                    logger.warn("Failed to start a Jibri session: ${exc.message}", exc)
                    return error(iq, StanzaError.Condition.internal_server_error, exc.message)
                }
            }
        }
    }

    /**
     * {@inheritDoc}
     */
    @Synchronized
    override fun onSessionStateChanged(
        jibriSession: JibriSession,
        newStatus: Status,
        failureReason: JibriIq.FailureReason?
    ) {
        if (!jibriSessionsList.contains(jibriSession)) {
            logger.error("onSessionStateChanged for unknown session: $jibriSession")
            return
        }

        publishJibriRecordingStatus(jibriSession, newStatus, failureReason)

        if (newStatus == Status.OFF) {
            jibriSessionsList.remove(jibriSession)
        }
    }

    /**
     * Sends the new jibri status as presence in the conference MUC.
     */
    private fun publishJibriRecordingStatus(
        changedSession: JibriSession,
        changedStatus: Status,
        changedFailureReason: JibriIq.FailureReason?
    ) {
        logger.info("Got jibri status $changedStatus and failure $changedFailureReason for session ${changedSession.sessionId}")
        
        val extensions = ArrayList<ExtensionElement>()

        for (session in jibriSessionsList) {
            val status = if (session === changedSession) changedStatus else session.status
            // Use failure reason only if it's the changed session, otherwise assume null (healthy/running)
            // Unless the session is stored in the list with a failure reason? No.
            val failureReason = if (session === changedSession) changedFailureReason else null 
            
            val recordingStatus = RecordingStatus().apply {
                this.status = status
                this.failureReason = failureReason
                sessionId = session.sessionId
                when (status) {
                    Status.ON -> initiator = session.initiator
                    Status.OFF -> initiator = session.terminator
                    else -> Unit
                }
                session.recordingMode.let {
                    if (it != RecordingMode.UNDEFINED) {
                        recordingMode = it
                    }
                }
            }
            extensions.add(recordingStatus)
        }
        
        logger.info("Publishing new jibri-recording-status list of size ${extensions.size} in: ${conference.roomName}")
        conference.setPresenceExtensions(extensions)
    }
}
