package com.bodyicoach.fit.listeners

import com.bodyicoach.fit.FitMessage.{Activity, Parameter, FitMessage}
import com.garmin.fit.Activity
import com.garmin.fit._
import org.reactivestreams.Publisher

import scala.collection.immutable.{Queue, HashMap}

/**
 * Created by ptaku on 6/13/15.
 *
 */
trait FitActivityFileMsgListener extends FileIdMesgListener
with ActivityMesgListener with SessionMesgListener
with LapMesgListener with RecordMesgListener with EventMesgListener
with MesgDefinitionListener with MesgListener
