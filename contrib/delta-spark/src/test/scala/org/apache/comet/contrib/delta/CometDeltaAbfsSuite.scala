/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.comet.contrib.delta

import java.io.File
import java.nio.file.{Files, Paths}

import org.apache.commons.io.FileUtils
import org.apache.spark.SparkConf
import org.apache.spark.sql.internal.SQLConf

import org.apache.comet.ExtendedExplainInfo
import org.apache.comet.hadoop.fs.FakeAbfsFileSystem

/**
 * Plans Delta scans over `abfss://<container>@<account>` paths served by [[FakeAbfsFileSystem]],
 * with authentication resolved offline by the hadoop-azure on the test classpath. Claimed scans
 * are only planned: running the native scan would send its requests to Azure.
 */
class CometDeltaAbfsSuite extends CometDeltaTestBase {

  private var rootDir: File = _

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.hadoop.fs.abfss.impl", classOf[FakeAbfsFileSystem].getName)
      .set("spark.hadoop.fs.abfss.impl.disable.cache", "true")

  override def beforeAll(): Unit = {
    val tmp = Files.createDirectories(Paths.get(System.getProperty("java.io.tmpdir")))
    rootDir = Files.createTempDirectory(tmp, "comet-delta-abfs").toFile
    super.beforeAll()
  }

  protected override def afterAll(): Unit = {
    if (rootDir != null) FileUtils.deleteDirectory(rootDir)
    super.afterAll()
  }

  private def localDir(name: String): String = new File(rootDir, name).getAbsolutePath

  private def abfss(container: String, account: String, dir: String): String =
    s"abfss://$container@$account.dfs.core.windows.net${localDir(dir)}"

  private def writeDelta(dir: String): Unit =
    spark.range(0, 10).toDF("id").write.format("delta").save(localDir(dir))

  private val accountKey =
    "fs.azure.account.key.accta.dfs.core.windows.net" -> "a2V5LWE="

  test("native Delta scan claims a table in one ABFS container") {
    writeDelta("delta-one-container")
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false", accountKey) {
      val df = spark.read.format("delta").load(abfss("data", "accta", "delta-one-container"))
      val plan = df.queryExecution.executedPlan
      assert(deltaNativeScans(df).size == 1, plan)
      val reasons = new ExtendedExplainInfo().getFallbackReasons(plan)
      assert(!reasons.exists(r => r.contains("userinfo") || r.contains("ABFS")), reasons)
    }
  }

  test("native Delta scan claims a table with deletion vectors in one ABFS container") {
    writeDelta("delta-dv-one-container")
    val path = localDir("delta-dv-one-container")
    spark.sql(
      s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
    spark.sql(s"DELETE FROM delta.`$path` WHERE id < 3")
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false", accountKey) {
      val df = spark.read.format("delta").load(abfss("data", "accta", "delta-dv-one-container"))
      val plan = df.queryExecution.executedPlan
      assert(deltaNativeScans(df).size == 1, plan)
      val reasons = new ExtendedExplainInfo().getFallbackReasons(plan)
      assert(!reasons.exists(r => r.contains("userinfo") || r.contains("ABFS")), reasons)
    }
  }

  test("native Delta scan with a Custom ABFS auth type falls back to Spark") {
    writeDelta("delta-custom-auth")
    withSQLConf("fs.azure.account.auth.type.accta.dfs.core.windows.net" -> "Custom", accountKey) {
      val df = spark.read.format("delta").load(abfss("data", "accta", "delta-custom-auth"))
      checkSparkAnswerAndFallbackReason(df, "auth type Custom")
      assert(deltaNativeScans(df).isEmpty)
    }
  }
}
