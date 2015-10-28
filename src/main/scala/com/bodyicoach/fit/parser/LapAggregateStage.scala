package com.bodyicoach.fit.parser

import akka.stream.stage.{Context, StageState, StatefulStage, SyncDirective}
import com.bodyicoach.fit.model.BiCData.{ActivityElem, Lap}

import scala.annotation.tailrec
import scala.collection.immutable.{HashSet, ListSet}

/**
 * Created by ptaku on 6/21/15.
 */


class LapAggregateStage(val maxRecordBuffer: Int) extends StatefulStage[ActivityElem, ActivityElem] {
  import com.bodyicoach.fit.model.BiCData._

  private var buffer = Vector[ActivityElem]()
  private var lastTimeStamp: Long = 0
  private var nextPossibleLapPos = 0
  private var currentDef: Set[Param] = Set[Param]()
  override def initial: StageState[ActivityElem, ActivityElem] = agregatingRecords

  def agregatingRecords: StageState[ActivityElem, ActivityElem] = new State {
    override def onPush(elem: ActivityElem, ctx: Context[ActivityElem]): SyncDirective = {
      def addToBufferAndEmit = {
        buffer = buffer :+ elem
        if (buffer.size > maxRecordBuffer)
          ctx.fail(new IllegalStateException(
            s"Data iems buffer exceeded. Has size ${buffer.size}. Max size is $maxRecordBuffer"))
        else emit(parseLaps(Vector.empty).iterator, ctx)
      }
      elem match {
        case Session(params, _, _) =>
          val sessionFields = currentDef.toSeq
          currentDef = Set()
          emit(List(Session(params, sessionFields, List())).iterator, ctx)
        case Record(_, _, _, _, ext) =>
          //println(s"Before ${currentDef.toString}")
          currentDef = currentDef ++ ext.map(_.asInstanceOf[Param])
          //dprintln(s"After ${currentDef.toString}")
          addToBufferAndEmit
        case _ => addToBufferAndEmit
      }
    }
  }


  @tailrec
  private def parseLaps(parsedLapsSoFar: Vector[Lap]): Vector[Lap] = {
    def lapPredicate(fitMessage: ActivityElem): Boolean = fitMessage.isInstanceOf[Lap]

    val firstLapMsgPos = buffer.indexWhere(lapPredicate, from = nextPossibleLapPos)

    if (firstLapMsgPos == -1) {
      nextPossibleLapPos = buffer.size
      parsedLapsSoFar
    } else {
      val bufferSlice = buffer.slice(0, firstLapMsgPos)
      val parsedLapRecords = bufferSlice.filter(_.isInstanceOf[Record]).asInstanceOf[Vector[Record]]
      //val definition = parsedLapRecord.head.ext.map(p => p.name)
      val lap = buffer(firstLapMsgPos).asInstanceOf[Lap]

      buffer = buffer.slice(0, firstLapMsgPos).filterNot(_.isInstanceOf[Record]) ++ buffer.drop(firstLapMsgPos + 1)
      nextPossibleLapPos = 0
      parseLaps(parsedLapsSoFar :+ Lap(lap.parameters, parsedLapRecords))
    }
  }

  def mergeDefinition(record: Record): Set[Param] = currentDef | record.ext.map(_.asInstanceOf[Param])
}
