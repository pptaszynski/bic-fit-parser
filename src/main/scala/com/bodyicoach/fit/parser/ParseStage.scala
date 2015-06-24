package com.bodyicoach.fit.parser

import akka.stream.stage.{SyncDirective, Context, StageState, StatefulStage}
import com.bodyicoach.fit.FitMessage._
import com.bodyicoach.fit.model.BicData

import scala.annotation.tailrec
import scala.collection.immutable.HashMap

/**
 * Created by ptaku on 6/21/15.
 */


class LapAggregatorStage(val maxRecordBuffer: Int) extends StatefulStage [FitMessage, BicData.Lap] {
  import com.bodyicoach.fit.model.BicData._

  private var buffer = Vector[FitMessage]()
  private var lastTimeStamp: Long = 0;
  private var nextPossibleLapPos = 0
  override def initial: StageState[FitMessage, Lap] = agregatingRecords

  def agregatingRecords: StageState[FitMessage, Lap] = new State {
    override def onPush(elem: FitMessage, ctx: Context[Lap]): SyncDirective = {
      buffer = buffer :+ elem
      if (buffer.size > maxRecordBuffer)
        ctx.fail(new IllegalStateException(
          s"Data iems buffer exceeded. Has size ${buffer.size}. Max size is $maxRecordBuffer"))
      else emit(parseLaps(Vector.empty).iterator, ctx)
    }
  }


  @tailrec
  private def parseLaps(parsedLapsSoFar: Vector[Lap]): Vector[Lap] = {
    def lapPredicate(fitMessage: FitMessage): Boolean = fitMessage.isInstanceOf[Lap]
    val firstLapMsgPos = buffer.indexWhere(lapPredicate, from = nextPossibleLapPos)
    if (firstLapMsgPos == -1) {
      nextPossibleLapPos = buffer.size
      parsedLapsSoFar
    } else {
      val bufferSlice = buffer.slice(0, firstLapMsgPos)
      val parsedLapRecord = bufferSlice.filter(_.isInstanceOf[Record]).asInstanceOf[Vector[Record]]
      val definition = parsedLapRecord.head.data.keys.toList
      val recordValues: List[List[Number]] = parsedLapRecord.map(r => r.data.values.toList).toList
      val lap = buffer(firstLapMsgPos).asInstanceOf[Lap]

      buffer = buffer.slice(0, firstLapMsgPos).filterNot(_.isInstanceOf[Record]) ++ buffer.drop(firstLapMsgPos + 1)
      nextPossibleLapPos = 0
      parseLaps(parsedLapsSoFar :+ Lap(lap.data, definition, recordValues))
    }
  }
}
