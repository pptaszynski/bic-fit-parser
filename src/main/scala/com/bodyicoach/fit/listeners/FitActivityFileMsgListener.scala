package com.bodyicoach.fit.listeners

import com.garmin.fit._

/**
 * Created by ptaku on 6/13/15.
 *
 */
trait FitActivityFileMsgListener extends FileIdMesgListener
with ActivityMesgListener with SessionMesgListener
with LapMesgListener with RecordMesgListener with EventMesgListener
with MesgDefinitionListener with MesgListener
