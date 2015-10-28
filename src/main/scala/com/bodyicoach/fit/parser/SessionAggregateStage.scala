package com.bodyicoach.fit.parser

import akka.stream.stage.{SyncDirective, Context, StageState, StatefulStage}
import com.bodyicoach.fit.model.BiCData.{Lap, Session, ActivityElem}

/**
 * Created by ptaku on 6/27/15.
 */
class SessionAggregateStage(val maxLaps: Int) extends StatefulStage[ActivityElem, Session] {
  var buffer: Vector[ActivityElem] = Vector[ActivityElem]()

  var startSearchingFrom: Int = 0


  def aggregatingSessions: StageState[ActivityElem, Session] = new State {

    def parseSessions(parsedSessions: Vector[Session]): Vector[Session] = {
      def sessionPredicate(activityElem: ActivityElem) = activityElem.isInstanceOf[Session]

      val sessionPos = buffer.indexWhere(sessionPredicate, startSearchingFrom)

      if (sessionPos == -1) {
        startSearchingFrom = buffer.size
        parsedSessions
      } else {
        val laps = buffer.slice(0, sessionPos).asInstanceOf[Vector[Lap]]
        val sessionMsg = buffer(sessionPos).asInstanceOf[Session]
        buffer = buffer.drop(sessionPos+1)
        startSearchingFrom = 0
        parseSessions(parsedSessions :+ Session(sessionMsg.parameters, sessionMsg.fields, laps))
      }
    }

    override def onPush(elem: ActivityElem, ctx: Context[Session]): SyncDirective = {
      buffer :+= elem
      if (buffer.size > maxLaps)
        ctx.fail(new IllegalStateException(
          s"Data iems buffer exceeded. Has size ${buffer.size}. Max size is $maxLaps"))
      else emit(parseSessions(Vector.empty).iterator, ctx)
    }
  }


  override def initial: StageState[ActivityElem, Session] = aggregatingSessions
}
