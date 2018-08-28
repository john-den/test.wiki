
 */
package com.abc.hca.util

import org.joda.time.DateTime;
import org.joda.time.format.DateTimeFormat;
import org.joda.time.format.DateTimeFormatter;

/**
 * @author abc
 * @version 1.0
 * 
 * Utility class for Date
 */

object DateUtil {
  
  /**
   * Returns the current data in the requested Date format
   */
  def getCurrentDate(format:String):String = {
    DateTimeFormat.forPattern(format).print(new DateTime());
  }
  
  def getPriorDateLookingBack(format:String,lookbackMonths:Int):String = {
    DateTimeFormat.forPattern(format).print(new DateTime().minusMonths(lookbackMonths));
  }
  
  def getHourOfDay():Int = {
    new DateTime().hourOfDay().get
  }

}
============================================

/*
 * Copyright (c) 2017, abc Inc. All rights reserved.
 * DO NOT ALTER OR REMOVE THIS FILE HEADER.
 *
 */

package com.abc.hca.util

import org.jasypt.encryption.pbe.StandardPBEStringEncryptor
import org.jasypt.salt.RandomSaltGenerator

/**
 * @author abc
 * @version 1.0
 *
 * General purpose utility for encrypting and de-crypting strings
 */
class EncryptionUtil {

  private val KEY = "8yewsdbasdF2sD6c4ASasdX17urfs20POASD"

  private val ALGORITHM = "PBEWithMD5AndDES"

  private val ITERATIONS = 500
  
  /**
   * Encrypts a given String
   * @param aValueToBeEncrypted
   * @return the encrypted String
   */
  def encrypt(aValueToBeEncrypted: String): String = {
      val enc = new StandardPBEStringEncryptor()
      enc.setAlgorithm(ALGORITHM)
      enc.setPassword(KEY)
      enc.setKeyObtentionIterations(ITERATIONS)
      enc.setSaltGenerator(new RandomSaltGenerator())
      enc.encrypt(aValueToBeEncrypted)
  }

  /**
   * Decrypts a given String
   * @param aEncryptedString
   * @return the decrypted String
   */
  def decrypt(aEncryptedString: String): String = {
      val enc = new StandardPBEStringEncryptor()
      enc.setAlgorithm(ALGORITHM)
      enc.setPassword(KEY)
      enc.setKeyObtentionIterations(ITERATIONS)
      enc.setSaltGenerator(new RandomSaltGenerator())
      enc.decrypt(aEncryptedString)
  }
}

object EncryptionUtil {

  private val _instance = new EncryptionUtil()

  def instance() = _instance

}

==========================


package com.abc.rdp.rs

import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.functions._
import org.apache.spark.sql.functions.explode
import org.apache.hadoop.fs.{ FileSystem, Path, FileUtil }
import com.abc.hca.util.DateUtil
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.expressions.WindowSpec
import org.apache.spark.sql.expressions
import org.apache.commons.lang3.RandomUtils
import org.apache.spark.sql.functions
import com.typesafe.config.Configdbctory

/**
 *
 * @author abc
 * @version 1.0
 *
 * Imports the HongkongCOB Info data
 */

class cbInformationag extends ETLStrategy with ImportTrait {

  override def importData() {
    val currentloadTime = DateUtil.getCurrentDate("yyyyMMddHHmmss")
    val sor_cd = "1104"
    val scrty_lvl_cd = "NULL"
    val load_log_key = getLoadLogKey
    val load_dt = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")
    val tblname = Configdbctory.load().getString("cbinfo.db.table.name")

    val load_strt_dtm = load_dt
    val loadlogaudittable = Configdbctory.load().getString("pgmintgt.audt.load.log.db.table.name")
    val clmcobinfotblname = tblname.split("""\.""").last

    val hiveContext = getHiveContext()
    import hiveContext.implicits._

    // Retain only those INPUT records whose lclc_last_act_dtm is greater than the lclc_last_act_dtm of Hive records
    var inputDF = getInput(hiveContext)
    var hiveDF = hiveContext.sql("SELECT * FROM " + tblname)
    val hivecccheaderDF = hiveContext.sql("SELECT lclc_id, lclc_last_act_dtm FROM " + Configdbctory.load().getString("ccch.db.table.name"))
    inputDF = inputDF.withColumn("sor_cd", lit(sor_cd)).withColumn("scrty_lvl_cd", lit(scrty_lvl_cd)).withColumn("load_log_key", lit(load_log_key)).withColumn("load_dt", lit(load_dt))
    inputDF = inputDF.selectExpr("CAST(lclc_id AS varchar(12))", "CAST(lclc_last_act_dtm AS timestamp)", "CAST(meme_ck AS decimal(10,0))", "clcb_cob_type", "CAST(clcb_cob_amt AS decimal(18,4))", "CAST(clcb_cob_disallow AS decimal(18,4))", "CAST(clcb_cob_allow AS decimal(18,4))", "CAST(clcb_cob_sanction AS decimal(18,4))", "CAST(clcb_cob_ded_amt AS decimal(18,4))", "CAST(clcb_cob_copay_amt AS decimal(18,4))", "CAST(clcb_cob_coins_amt AS decimal(18,4))", "CAST(clcb_cob_reas_cd AS varchar(5))", "CAST(clcb_lock_token AS decimal(5,0))", "CAST(atxr_source_id AS timestamp)", "sor_cd", "scrty_lvl_cd", "CAST(load_log_key AS bigint)", "CAST(load_dt AS TIMESTAMP)")
    inputDF = inputDF.as("inputfeed").join(hivecccheaderDF.as("hive"), $"hive.lclc_id" === $"inputfeed.lclc_id", "left").filter(($"inputfeed.lclc_last_act_dtm" >= $"hive.lclc_last_act_dtm") || ($"hive.lclc_id".isNull)).select("inputfeed.lclc_id", "inputfeed.meme_ck", "inputfeed.clcb_cob_type", "inputfeed.clcb_cob_amt", "inputfeed.clcb_cob_disallow", "inputfeed.clcb_cob_allow", "inputfeed.clcb_cob_sanction", "inputfeed.clcb_cob_ded_amt", "inputfeed.clcb_cob_copay_amt", "inputfeed.clcb_cob_coins_amt", "inputfeed.clcb_cob_reas_cd", "inputfeed.clcb_lock_token", "inputfeed.atxr_source_id", "inputfeed.sor_cd", "inputfeed.scrty_lvl_cd", "inputfeed.load_log_key", "inputfeed.load_dt")

    // Determine the Hive records that need to be updated (purged). 
    val updateDF = hiveDF.as("hive").join(inputDF.as("inputfeed"), $"hive.lclc_id" === $"inputfeed.lclc_id", "inner").select("hive.lclc_id", "hive.meme_ck", "hive.clcb_cob_type", "hive.clcb_cob_amt", "hive.clcb_cob_disallow", "hive.clcb_cob_allow", "hive.clcb_cob_sanction", "hive.clcb_cob_ded_amt", "hive.clcb_cob_copay_amt", "hive.clcb_cob_coins_amt", "hive.clcb_cob_reas_cd", "hive.clcb_lock_token", "hive.atxr_source_id", "hive.sor_cd", "hive.scrty_lvl_cd", "hive.load_log_key", "hive.load_dt")
    hiveDF = hiveDF.except(updateDF).unionAll(inputDF).repartition(500)

    val newTargetHivefolder = Configdbctory.load().getString("cbinfo.db.table.hdfs.folder").concat(currentloadTime)
    val hdfs = FileSystem.get(getHadoopConfiguration)
    hdfs.mkdirs(new Path(newTargetHivefolder))

    hiveContext.setConf("spark.sql.parquet.compression.codec", "snappy")
    hiveDF.write.mode(SaveMode.Overwrite).parquet(newTargetHivefolder)

    val alterTblSql = String.format("ALTER TABLE %s SET LOCATION \'%s\'", tblname, newTargetHivefolder)
    hiveContext.sql(alterTblSql)

    val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

    // Identify the type of ETL Load process and insert into audit table
//    if (this.isInstanceOf[com.abc.hca.pi.smialc.recon.ReconTrait]) {
//      insertLoadLogTable(hiveContext, loadlogaudittable, load_log_key, clmcobinfotblname, load_strt_dtm, load_end_dtm, "R")
//    } else if (this.isInstanceOf[com.abc.hca.pi.smialc.ImportTrait]) {
//      insertLoadLogTable(hiveContext, loadlogaudittable, load_log_key, clmcobinfotblname, load_strt_dtm, load_end_dtm, "A")
//    }

  }

  def getInput(hiveContext: org.apache.spark.sql.hive.HiveContext) = {
    import hiveContext.implicits._

    // Reading JSON Files
    var jsonDF = hiveContext.read.json(Configdbctory.load().getString("json.hdfs.folder")).select($"lclc_id", $"lclc_last_act_dtm", explode($"smialccobinfo").as("cobinfo_flat"))
    jsonDF = jsonDF.select("lclc_id", "lclc_last_act_dtm", "cobinfo_flat.meme_ck", "cobinfo_flat.clcb_cob_type", "cobinfo_flat.clcb_cob_amt", "cobinfo_flat.clcb_cob_disallow", "cobinfo_flat.clcb_cob_allow", "cobinfo_flat.clcb_cob_sanction", "cobinfo_flat.clcb_cob_ded_amt", "cobinfo_flat.clcb_cob_copay_amt", "cobinfo_flat.clcb_cob_coins_amt", "cobinfo_flat.clcb_cob_reas_cd", "cobinfo_flat.clcb_lock_token", "cobinfo_flat.atxr_source_id")
    val inputPartitionDF = Window.partitionBy(jsonDF("lclc_id")).orderBy(jsonDF("lclc_last_act_dtm").desc)
    jsonDF = jsonDF.withColumn("JsonRank", rank().over(inputPartitionDF))
    jsonDF = jsonDF.filter(jsonDF("JsonRank") === 1)
    jsonDF
  }

}

=========================


package com.abc.rdp.rs

import org.apache.commons.lang3.RandomUtils
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.explode
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.functions.rank
import com.abc.hca.util.DateUtil
import com.typesafe.config.Configdbctory

/**
 *
 * @author abc
 * @version 1.0
 *
 * Imports the HongkongLLL data
 */

class cccLLLsag extends ETLStrategy with ImportTrait {

  override def importData() {
    val currentloadTime = DateUtil.getCurrentDate("yyyyMMddHHmmss")
    val sor_cd = "1104"
    val scrty_lvl_cd = "NULL"
    val load_log_key = getLoadLogKey
    val load_dt = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")
    val tblname = Configdbctory.load().getString("cccLLL.db.table.name")

    val load_strt_dtm = load_dt
    val loadlogaudittable = Configdbctory.load().getString("pgmintgt.audt.load.log.db.table.name")
    val cccLLLtblname = tblname.split("""\.""").last

    val hiveContext = getHiveContext()
    import hiveContext.implicits._

    // Retain only those INPUT records whose lclc_last_act_dtm is greater than the lclc_last_act_dtm of Hive records
    var inputDF = getInput(hiveContext)
    var hiveDF = hiveContext.sql("SELECT * FROM " + tblname)

    val hivecccheaderDF = hiveContext.sql("SELECT lclc_id, lclc_last_act_dtm FROM " + Configdbctory.load().getString("ccch.db.table.name"))
    inputDF = inputDF.withColumn("sor_cd", lit(sor_cd)).withColumn("scrty_lvl_cd", lit(scrty_lvl_cd)).withColumn("load_log_key", lit(load_log_key)).withColumn("load_dt", lit(load_dt))
    inputDF = inputDF.as("inputfeed").join(hivecccheaderDF.as("hive"), $"hive.lclc_id" === $"inputfeed.lclc_id", "left").filter(($"inputfeed.lclc_last_act_dtm" >= $"hive.lclc_last_act_dtm") || ($"hive.lclc_id".isNull)).selectExpr("inputfeed.lclc_id", "CAST(inputfeed.cdml_seq_no AS decimal(5,0))", "CAST(inputfeed.meme_ck AS decimal(10,0))", "inputfeed.prpr_id", "inputfeed.lobd_id", "inputfeed.pdvc_lobd_ptr", "inputfeed.crpl_pool_id", "inputfeed.crfd_fund_id", "inputfeed.cdml_cur_sts", "inputfeed.sepy_pfx", "inputfeed.ltlt_pfx", "inputfeed.dede_pfx", "inputfeed.sepc_price_id", "inputfeed.rcrc_id", "inputfeed.sese_id", "inputfeed.sese_rule", "inputfeed.pscd_id", "inputfeed.ipcd_id", "inputfeed.idcd_id", "inputfeed.idcd_id_rel", "inputfeed.cdml_from_dt", "inputfeed.cdml_to_dt", "inputfeed.cdml_room_type", "CAST(inputfeed.cdml_chg_amt AS decimal(18,4))", "inputfeed.cdml_anes_phy_stat", "CAST(inputfeed.cdml_hcpcs_amt AS decimal(18,4))", "CAST(inputfeed.cdml_consider_chg AS decimal(18,4))", "CAST(inputfeed.cdml_allow AS decimal(18,4))", "CAST(inputfeed.cdml_units AS decimal(5,0))", "CAST(inputfeed.cdml_units_allow AS decimal(5,0))", "CAST(inputfeed.cdml_ded_amt AS decimal(18,4))", "CAST(inputfeed.cdml_ded_acc_no AS decimal(5,0))", "CAST(inputfeed.cdml_copay_amt AS decimal(18,4))", "CAST(inputfeed.cdml_coins_amt AS decimal(18,4))", "CAST(inputfeed.cdml_risk_wh_amt AS decimal(18,4))", "CAST(inputfeed.cdml_paid_amt AS decimal(18,4))", "CAST(inputfeed.cdml_disall_amt AS decimal(18,4))", "inputfeed.cdml_disall_excd", "CAST(inputfeed.cdml_ag_price AS decimal(18,4))", "CAST(inputfeed.cdml_pf_price AS decimal(18,4))", "CAST(inputfeed.cdml_ip_price AS decimal(18,4))", "CAST(inputfeed.cdml_se_price AS decimal(18,4))", "CAST(inputfeed.cdml_disc_amt AS decimal(18,4))", "CAST(inputfeed.cdml_sup_disc_amt AS decimal(18,4))", "CAST(inputfeed.cdml_its_disc_amt AS decimal(18,4))", "inputfeed.cdml_price_ind", "inputfeed.cdml_cl_ntwk_ind", "inputfeed.cdml_ref_ind", "inputfeed.cdml_pc_ind", "inputfeed.cdml_cap_ind", "CAST(inputfeed.cdml_sb_pymt_amt AS decimal(18,4))", "CAST(inputfeed.cdml_pr_pymt_amt AS decimal(18,4))", "CAST(inputfeed.cdml_pre_paid_amt AS decimal(18,4))", "inputfeed.rptc_rpt_cat", "inputfeed.cdml_sepy_exp_cat", "inputfeed.cdml_sepy_acct_cat", "inputfeed.cdml_umref_id", "CAST(inputfeed.cdml_refsv_seq_no AS decimal(5,0))", "inputfeed.cdml_umauth_id", "CAST(inputfeed.cdml_authsv_seq_no AS decimal(5,0))", "inputfeed.cdml_pre_auth_ind", "inputfeed.cdml_pos_ind", "inputfeed.cdml_eob_excd", "CAST(inputfeed.cdml_oop_calc_base AS decimal(18,4))", "inputfeed.cdml_ipcd_mod2", "inputfeed.cdml_ipcd_mod3", "inputfeed.cdml_ipcd_mod4", "inputfeed.cdml_clmd_type2", "inputfeed.cdml_clmd_type3", "inputfeed.cdml_clmd_type4", "inputfeed.cdml_clmd_type5", "inputfeed.cdml_clmd_type6", "inputfeed.cdml_clmd_type7", "inputfeed.cdml_clmd_type8", "inputfeed.apcd_id", "inputfeed.apsi_sts_ind", "CAST(inputfeed.cdml_ext_LLL_no AS decimal(5,0))", "inputfeed.cdml_mu_edit_ind", "inputfeed.cdml_gwid", "CAST(inputfeed.cdml_tot_pa_liab AS decimal(18,4))", "CAST(inputfeed.cdml_dis_pa_liab AS decimal(18,4))", "inputfeed.idcd_id_sub", "inputfeed.idcd_id_sub_rel", "inputfeed.idcd_id_trans", "inputfeed.idcd_id_trans_rel", "inputfeed.prcf_mctr_spec", "CAST(inputfeed.cdml_lock_token AS decimal(5,0))", "inputfeed.atxr_source_id", "inputfeed.ehbd_id_nvl", "inputfeed.sor_cd", "inputfeed.scrty_lvl_cd", "cast(inputfeed.load_log_key AS BIGINT)", "cast(inputfeed.load_dt as timestamp)")

    // Determine the Hive records that need to be updated (purged). 
    val updateDF = hiveDF.as("hive").join(inputDF.as("inputfeed"), $"hive.lclc_id" === $"inputfeed.lclc_id" && $"hive.cdml_seq_no" === $"inputfeed.cdml_seq_no", "inner").select("hive.lclc_id", "hive.cdml_seq_no", "hive.meme_ck", "hive.prpr_id", "hive.lobd_id", "hive.pdvc_lobd_ptr", "hive.crpl_pool_id", "hive.crfd_fund_id", "hive.cdml_cur_sts", "hive.sepy_pfx", "hive.ltlt_pfx", "hive.dede_pfx", "hive.sepc_price_id", "hive.rcrc_id", "hive.sese_id", "hive.sese_rule", "hive.pscd_id", "hive.ipcd_id", "hive.idcd_id", "hive.idcd_id_rel", "hive.cdml_from_dt", "hive.cdml_to_dt", "hive.cdml_room_type", "hive.cdml_chg_amt", "hive.cdml_anes_phy_stat", "hive.cdml_hcpcs_amt", "hive.cdml_consider_chg", "hive.cdml_allow", "hive.cdml_units", "hive.cdml_units_allow", "hive.cdml_ded_amt", "hive.cdml_ded_acc_no", "hive.cdml_copay_amt", "hive.cdml_coins_amt", "hive.cdml_risk_wh_amt", "hive.cdml_paid_amt", "hive.cdml_disall_amt", "hive.cdml_disall_excd", "hive.cdml_ag_price", "hive.cdml_pf_price", "hive.cdml_ip_price", "hive.cdml_se_price", "hive.cdml_disc_amt", "hive.cdml_sup_disc_amt", "hive.cdml_its_disc_amt", "hive.cdml_price_ind", "hive.cdml_cl_ntwk_ind", "hive.cdml_ref_ind", "hive.cdml_pc_ind", "hive.cdml_cap_ind", "hive.cdml_sb_pymt_amt", "hive.cdml_pr_pymt_amt", "hive.cdml_pre_paid_amt", "hive.rptc_rpt_cat", "hive.cdml_sepy_exp_cat", "hive.cdml_sepy_acct_cat", "hive.cdml_umref_id", "hive.cdml_refsv_seq_no", "hive.cdml_umauth_id", "hive.cdml_authsv_seq_no", "hive.cdml_pre_auth_ind", "hive.cdml_pos_ind", "hive.cdml_eob_excd", "hive.cdml_oop_calc_base", "hive.cdml_ipcd_mod2", "hive.cdml_ipcd_mod3", "hive.cdml_ipcd_mod4", "hive.cdml_clmd_type2", "hive.cdml_clmd_type3", "hive.cdml_clmd_type4", "hive.cdml_clmd_type5", "hive.cdml_clmd_type6", "hive.cdml_clmd_type7", "hive.cdml_clmd_type8", "hive.apcd_id", "hive.apsi_sts_ind", "hive.cdml_ext_LLL_no", "hive.cdml_mu_edit_ind", "hive.cdml_gwid", "hive.cdml_tot_pa_liab", "hive.cdml_dis_pa_liab", "hive.idcd_id_sub", "hive.idcd_id_sub_rel", "hive.idcd_id_trans", "hive.idcd_id_trans_rel", "hive.prcf_mctr_spec", "hive.cdml_lock_token", "hive.atxr_source_id", "hive.ehbd_id_nvl", "hive.sor_cd", "hive.scrty_lvl_cd", "hive.load_log_key", "hive.load_dt")
    hiveDF = hiveDF.except(updateDF).unionAll(inputDF).repartition(2500)

    val newTargetHivefolder = Configdbctory.load().getString("cccLLL.db.table.hdfs.folder").concat(currentloadTime)
    val hdfs = FileSystem.get(getHadoopConfiguration)
    hdfs.mkdirs(new Path(newTargetHivefolder))

    hiveContext.setConf("spark.sql.parquet.compression.codec", "snappy")
    hiveDF.write.mode(SaveMode.Overwrite).parquet(newTargetHivefolder)

    val alterTblSql = String.format("ALTER TABLE %s SET LOCATION \'%s\'", tblname, newTargetHivefolder)
    hiveContext.sql(alterTblSql)

    val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

    // Identify the type of ETL Load process and insert into audit table
    if (this.isInstanceOf[com.abc.hca.pi.smialc.recon.ReconTrait]) {
      insertLoadLogTable(hiveContext, loadlogaudittable, load_log_key, cccLLLtblname, load_strt_dtm, load_end_dtm, "R")
    } else if (this.isInstanceOf[com.abc.hca.pi.smialc.ImportTrait]) {
      insertLoadLogTable(hiveContext, loadlogaudittable, load_log_key, cccLLLtblname, load_strt_dtm, load_end_dtm, "A")
    }
  }

  def getInput(hiveContext: org.apache.spark.sql.hive.HiveContext) = {
    import hiveContext.implicits._

    // Reading JSON Files
    var jsonDF = hiveContext.read.json(Configdbctory.load().getString("json.hdfs.folder")).select($"lclc_id", $"lclc_last_act_dtm", explode($"LLLs").as("cl_flat"))
    jsonDF = jsonDF.select("lclc_id", "lclc_last_act_dtm", "cl_flat.cdml_seq_no", "cl_flat.meme_ck", "cl_flat.prpr_id", "cl_flat.lobd_id", "cl_flat.pdvc_lobd_ptr", "cl_flat.crpl_pool_id", "cl_flat.crfd_fund_id", "cl_flat.cdml_cur_sts", "cl_flat.sepy_pfx", "cl_flat.ltlt_pfx", "cl_flat.dede_pfx", "cl_flat.sepc_price_id", "cl_flat.rcrc_id", "cl_flat.sese_id", "cl_flat.sese_rule", "cl_flat.pscd_id", "cl_flat.ipcd_id", "cl_flat.idcd_id", "cl_flat.idcd_id_rel", "cl_flat.cdml_from_dt", "cl_flat.cdml_to_dt", "cl_flat.cdml_room_type", "cl_flat.cdml_chg_amt", "cl_flat.cdml_anes_phy_stat", "cl_flat.cdml_hcpcs_amt", "cl_flat.cdml_consider_chg", "cl_flat.cdml_allow", "cl_flat.cdml_units", "cl_flat.cdml_units_allow", "cl_flat.cdml_ded_amt", "cl_flat.cdml_ded_acc_no", "cl_flat.cdml_copay_amt", "cl_flat.cdml_coins_amt", "cl_flat.cdml_risk_wh_amt", "cl_flat.cdml_paid_amt", "cl_flat.cdml_disall_amt", "cl_flat.cdml_disall_excd", "cl_flat.cdml_ag_price", "cl_flat.cdml_pf_price", "cl_flat.cdml_ip_price", "cl_flat.cdml_se_price", "cl_flat.cdml_disc_amt", "cl_flat.cdml_sup_disc_amt", "cl_flat.cdml_its_disc_amt", "cl_flat.cdml_price_ind", "cl_flat.cdml_cl_ntwk_ind", "cl_flat.cdml_ref_ind", "cl_flat.cdml_pc_ind", "cl_flat.cdml_cap_ind", "cl_flat.cdml_sb_pymt_amt", "cl_flat.cdml_pr_pymt_amt", "cl_flat.cdml_pre_paid_amt", "cl_flat.rptc_rpt_cat", "cl_flat.cdml_sepy_exp_cat", "cl_flat.cdml_sepy_acct_cat", "cl_flat.cdml_umref_id", "cl_flat.cdml_refsv_seq_no", "cl_flat.cdml_umauth_id", "cl_flat.cdml_authsv_seq_no", "cl_flat.cdml_pre_auth_ind", "cl_flat.cdml_pos_ind", "cl_flat.cdml_eob_excd", "cl_flat.cdml_oop_calc_base", "cl_flat.cdml_ipcd_mod2", "cl_flat.cdml_ipcd_mod3", "cl_flat.cdml_ipcd_mod4", "cl_flat.cdml_clmd_type2", "cl_flat.cdml_clmd_type3", "cl_flat.cdml_clmd_type4", "cl_flat.cdml_clmd_type5", "cl_flat.cdml_clmd_type6", "cl_flat.cdml_clmd_type7", "cl_flat.cdml_clmd_type8", "cl_flat.apcd_id", "cl_flat.apsi_sts_ind", "cl_flat.cdml_ext_LLL_no", "cl_flat.cdml_mu_edit_ind", "cl_flat.cdml_gwid", "cl_flat.cdml_tot_pa_liab", "cl_flat.cdml_dis_pa_liab", "cl_flat.idcd_id_sub", "cl_flat.idcd_id_sub_rel", "cl_flat.idcd_id_trans", "cl_flat.idcd_id_trans_rel", "cl_flat.prcf_mctr_spec", "cl_flat.cdml_lock_token", "cl_flat.atxr_source_id", "cl_flat.ehbd_id_nvl")
    jsonDF = jsonDF.selectExpr("CAST(lclc_id AS varchar(12))", "CAST(cdml_seq_no AS decimal(5,0))", "CAST(lclc_last_act_dtm AS timestamp)", "CAST(meme_ck AS decimal(10,0))", "prpr_id", "lobd_id", "pdvc_lobd_ptr", "crpl_pool_id", "crfd_fund_id", "cdml_cur_sts", "sepy_pfx", "ltlt_pfx", "dede_pfx", "sepc_price_id", "rcrc_id", "sese_id", "sese_rule", "pscd_id", "ipcd_id", "idcd_id", "idcd_id_rel", "CAST(cdml_from_dt AS timestamp)", "CAST(cdml_to_dt AS timestamp)", "cdml_room_type", "CAST(cdml_chg_amt AS decimal(18,4))", "cdml_anes_phy_stat", "CAST(cdml_hcpcs_amt AS decimal(18,4))", "CAST(cdml_consider_chg AS decimal(18,4))", "CAST(cdml_allow AS decimal(18,4))", "CAST(cdml_units AS decimal(5,0))", "CAST(cdml_units_allow AS decimal(5,0))", "CAST(cdml_ded_amt AS decimal(18,4))", "CAST(cdml_ded_acc_no AS decimal(5,0)) ", "CAST(cdml_copay_amt AS decimal(18,4))", "CAST(cdml_coins_amt AS decimal(18,4))", "CAST(cdml_risk_wh_amt AS decimal(18,4))", "CAST(cdml_paid_amt AS decimal(18,4))", "CAST(cdml_disall_amt AS decimal(18,4))", "cdml_disall_excd", "CAST(cdml_ag_price AS decimal(18,4))", "CAST(cdml_pf_price AS decimal(18,4))", "CAST(cdml_ip_price AS decimal(18,4))", "CAST(cdml_se_price AS decimal(18,4))", "CAST(cdml_disc_amt AS decimal(18,4))", "CAST(cdml_sup_disc_amt AS decimal(18,4))", "CAST(cdml_its_disc_amt AS decimal(18,4))", "cdml_price_ind", "cdml_cl_ntwk_ind", "cdml_ref_ind", "cdml_pc_ind", "cdml_cap_ind", "CAST(cdml_sb_pymt_amt AS decimal(18,4))", "CAST(cdml_pr_pymt_amt AS decimal(18,4))", "CAST(cdml_pre_paid_amt AS decimal(18,4))", "rptc_rpt_cat", "cdml_sepy_exp_cat", "cdml_sepy_acct_cat", "cdml_umref_id", "CAST(cdml_refsv_seq_no AS decimal(5,0))", "cdml_umauth_id", "CAST(cdml_authsv_seq_no AS decimal(5,0))", "cdml_pre_auth_ind", "cdml_pos_ind", "cdml_eob_excd", "CAST(cdml_oop_calc_base AS decimal(18,4))", "cdml_ipcd_mod2", "cdml_ipcd_mod3", "cdml_ipcd_mod4", "cdml_clmd_type2", "cdml_clmd_type3", "cdml_clmd_type4", "cdml_clmd_type5", "cdml_clmd_type6", "cdml_clmd_type7", "cdml_clmd_type8", "apcd_id", "apsi_sts_ind", "CAST(cdml_ext_LLL_no AS decimal(5,0))", "cdml_mu_edit_ind", "cdml_gwid", "CAST(cdml_tot_pa_liab AS decimal(18,4))", "CAST(cdml_dis_pa_liab AS decimal(18,4))", "idcd_id_sub", "idcd_id_sub_rel", "idcd_id_trans", "idcd_id_trans_rel", "prcf_mctr_spec", "CAST(cdml_lock_token AS decimal(5,0))", "CAST(atxr_source_id AS timestamp)", "ehbd_id_nvl")
    val inputPartitionDF = Window.partitionBy(jsonDF("lclc_id"), jsonDF("cdml_seq_no")).orderBy(jsonDF("lclc_last_act_dtm").desc)
    jsonDF = jsonDF.withColumn("JsonRank", rank().over(inputPartitionDF))
    jsonDF = jsonDF.filter(jsonDF("JsonRank") === 1)
    jsonDF
  }

}
========================================



package com.abc.rdp.rs

import org.apache.commons.lang3.RandomUtils
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.functions.rank

import com.abc.hca.util.DateUtil
import com.typesafe.config.Configdbctory

/**
 *
 * @author T abc
 *  
 * @version 1.0
 *
 * Imports the smialc data
 */

class smialcag extends ETLStrategy with ImportTrait {

  override def importData() {
    val currentloadTime = DateUtil.getCurrentDate("yyyyMMddHHmmss")
    val sor_cd = "1104"
    val scrty_lvl_cd = "NULL"
    val load_log_key = getLoadLogKey
    val load_dt = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")
    val tblname = Configdbctory.load().getString("ccch.db.table.name")
    val load_strt_dtm = load_dt
    val loadlogaudittable = Configdbctory.load().getString("pgmintgt.audt.load.log.db.table.name")
    val cccheadertblname = tblname.split("""\.""").last

    val hiveContext = getHiveContext()
    import hiveContext.implicits._

    var inputDF = getInput(hiveContext)
    inputDF = inputDF.withColumn("sor_cd", lit(sor_cd)).withColumn("scrty_lvl_cd", lit(scrty_lvl_cd)).withColumn("load_log_key", lit(load_log_key)).withColumn("load_dt", lit(load_dt))

    var hiveDF = hiveContext.sql("SELECT * FROM " + tblname)

    // Retain only those INPUT records whose lclc_last_act_dtm is greater than the lclc_last_act_dtm of Hive records
    inputDF = inputDF.as("input").join(hiveDF.as("hive"), $"input.lclc_id" === $"hive.lclc_id", "left").filter($"input.lclc_last_act_dtm" >= $"hive.lclc_last_act_dtm" || $"hive.lclc_id".isNull).
      selectExpr("input.lclc_id", "CAST(input.meme_ck AS decimal(10,0))", "CAST(input.grgr_ck AS decimal(10,0))", "CAST(input.sbsb_ck AS decimal(10,0))", "CAST(input.sgsg_ck AS decimal(10,0))", "input.lclc_cl_type", "input.lclc_cl_sub_type", "input.lclc_pre_price_ind", "input.lclc_cur_sts", "input.clst_mctr_reas", "cast(input.clst_seq_no AS Decimal(5,0))", "input.lclc_site", "input.lclc_last_act_dtm", "input.lclc_input_dt", "input.lclc_recd_dt", "input.lclc_acpt_dtm", "input.lclc_paid_dt", "input.lclc_next_rev_dt", "input.lclc_low_svc_dt", "input.lclc_high_svc_dt", "input.lclc_id_adj_to", "input.lclc_id_adj_from", "input.lclc_id_crte_from", "input.cspd_cat", "input.pzap_id", "input.cscs_id", "input.cspi_id", "input.pdpd_id", "input.mepe_fi", "input.mepe_pn_entry_dt", "input.lclc_cobra_ind", "CAST(input.lclc_me_age AS decimal(5,0))", "input.meme_rel", "input.meme_sex", "input.meme_record_no", "input.meme_hicn", "input.nwpe_pfx", "input.nwpr_pfx", "input.nwcr_pfx", "input.pdbc_pfx_nppr", "input.pdbc_pfx_sedf", "input.prac_pfx", "input.pcag_pfx", "input.mdpc_pfx", "input.nwnw_id", "input.agag_id", "input.lclc_med_assgn_ind", "input.lclc_pay_pr_ind", "input.lclc_payee_pr_id", "input.lclc_rel_info_ind", "input.lclc_other_bn_ind", "input.lclc_acd_ind", "input.lclc_acd_state", "input.lclc_acd_dt", "CAST(input.lclc_acd_amt AS decimal(18,4))", "input.lclc_curr_ill_dt", "input.lclc_simi_ill_dt", "input.prpr_id", "input.lclc_pr_ss_ein_ind", "input.lclc_ntwk_ind", "input.lclc_pcp_ind", "input.lclc_prpr_id_pcp", "input.lclc_prpr_id_ref", "input.lclc_pa_acct_no", "input.lclc_ext_auth_no", "CAST(input.lclc_pa_paid_amt AS decimal(18,4))", "CAST(input.lclc_tot_chg AS decimal(18,4))", "CAST(input.lclc_tot_payable AS decimal(18,4))", "input.lclc_drag_or_ind", "input.lclc_drag_dt", "input.lclc_input_meth", "input.lclc_aiai_eob_ind", "input.lclc_eob_excd_id", "input.lclc_batch_id", "input.lclc_batch_action", "input.lclc_ce_ind", "input.lclc_cap_ind", "input.lclc_ag_source", "input.pdds_prod_type", "input.pdds_mctr_bcat", "input.lclc_micro_id", "input.lclc_unabl_from_dt", "input.lclc_unabl_to_dt", "input.lclc_relhp_from_dt", "input.lclc_relhp_to_dt", "input.lclc_out_lab_ind", "input.lclc_mecd_resub_no", "input.prad_type", "input.lclc_pca_ind", "input.lclc_ooa_ind", "input.lclc_ext_ref_ind", "input.lclc_rad_enc_ind", "input.lclc_rec_enc_ind", "input.lclc_cob_eob_ind", "input.lclc_pap_eob_ind", "input.lclc_hsa_ind", "input.lclc_rel_lclc_id", "input.usus_id", "CAST(input.lclc_lock_token AS decimal(5,0))", "input.atxr_source_id", "input.lclc_sec_adjud_nvl", "input.sor_cd", "input.scrty_lvl_cd", "cast(input.load_log_key AS BIGINT)", "cast(input.load_dt AS timestamp)")

    // Determine the Hive records that need to be updated (purged)
    val updateDF = hiveDF.as("hive").join(inputDF.as("input"), $"hive.lclc_id" === $"input.lclc_id", "inner").select("hive.lclc_id", "hive.meme_ck", "hive.grgr_ck", "hive.sbsb_ck", "hive.sgsg_ck", "hive.lclc_cl_type", "hive.lclc_cl_sub_type", "hive.lclc_pre_price_ind", "hive.lclc_cur_sts", "hive.clst_mctr_reas", "hive.clst_seq_no", "hive.lclc_site", "hive.lclc_last_act_dtm", "hive.lclc_input_dt", "hive.lclc_recd_dt", "hive.lclc_acpt_dtm", "hive.lclc_paid_dt", "hive.lclc_next_rev_dt", "hive.lclc_low_svc_dt", "hive.lclc_high_svc_dt", "hive.lclc_id_adj_to", "hive.lclc_id_adj_from", "hive.lclc_id_crte_from", "hive.cspd_cat", "hive.pzap_id", "hive.cscs_id", "hive.cspi_id", "hive.pdpd_id", "hive.mepe_fi", "hive.mepe_pn_entry_dt", "hive.lclc_cobra_ind", "hive.lclc_me_age", "hive.meme_rel", "hive.meme_sex", "hive.meme_record_no", "hive.meme_hicn", "hive.nwpe_pfx", "hive.nwpr_pfx", "hive.nwcr_pfx", "hive.pdbc_pfx_nppr", "hive.pdbc_pfx_sedf", "hive.prac_pfx", "hive.pcag_pfx", "hive.mdpc_pfx", "hive.nwnw_id", "hive.agag_id", "hive.lclc_med_assgn_ind", "hive.lclc_pay_pr_ind", "hive.lclc_payee_pr_id", "hive.lclc_rel_info_ind", "hive.lclc_other_bn_ind", "hive.lclc_acd_ind", "hive.lclc_acd_state", "hive.lclc_acd_dt", "hive.lclc_acd_amt", "hive.lclc_curr_ill_dt", "hive.lclc_simi_ill_dt", "hive.prpr_id", "hive.lclc_pr_ss_ein_ind", "hive.lclc_ntwk_ind", "hive.lclc_pcp_ind", "hive.lclc_prpr_id_pcp", "hive.lclc_prpr_id_ref", "hive.lclc_pa_acct_no", "hive.lclc_ext_auth_no", "hive.lclc_pa_paid_amt", "hive.lclc_tot_chg", "hive.lclc_tot_payable", "hive.lclc_drag_or_ind", "hive.lclc_drag_dt", "hive.lclc_input_meth", "hive.lclc_aiai_eob_ind", "hive.lclc_eob_excd_id", "hive.lclc_batch_id", "hive.lclc_batch_action", "hive.lclc_ce_ind", "hive.lclc_cap_ind", "hive.lclc_ag_source", "hive.pdds_prod_type", "hive.pdds_mctr_bcat", "hive.lclc_micro_id", "hive.lclc_unabl_from_dt", "hive.lclc_unabl_to_dt", "hive.lclc_relhp_from_dt", "hive.lclc_relhp_to_dt", "hive.lclc_out_lab_ind", "hive.lclc_mecd_resub_no", "hive.prad_type", "hive.lclc_pca_ind", "hive.lclc_ooa_ind", "hive.lclc_ext_ref_ind", "hive.lclc_rad_enc_ind", "hive.lclc_rec_enc_ind", "hive.lclc_cob_eob_ind", "hive.lclc_pap_eob_ind", "hive.lclc_hsa_ind", "hive.lclc_rel_lclc_id", "hive.usus_id", "hive.lclc_lock_token", "hive.atxr_source_id", "hive.lclc_sec_adjud_nvl", "hive.sor_cd", "hive.scrty_lvl_cd", "hive.load_log_key", "hive.load_dt")
    hiveDF = hiveDF.except(updateDF).unionAll(inputDF).repartition(1500)

    val newTargetHivefolder = Configdbctory.load().getString("ccch.db.table.hdfs.folder").concat(currentloadTime)
    val hdfs = FileSystem.get(getHadoopConfiguration)
    hdfs.mkdirs(new Path(newTargetHivefolder))

    hiveContext.setConf("spark.sql.parquet.compression.codec", "snappy")
    hiveDF.write.mode(SaveMode.Overwrite).parquet(newTargetHivefolder)

    val alterTblSql = String.format("ALTER TABLE %s SET LOCATION \'%s\'", tblname, newTargetHivefolder)
    hiveContext.sql(alterTblSql)

    val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

    // Identify the type of ETL Load process and insert into audit table
    if (this.isInstanceOf[com.abc.hca.pi.smialc.recon.ReconTrait]) {
      insertLoadLogTable(hiveContext, loadlogaudittable, load_log_key, cccheadertblname, load_strt_dtm, load_end_dtm, "R")
    } else if (this.isInstanceOf[com.abc.hca.pi.smialc.ImportTrait]) {
      insertLoadLogTable(hiveContext, loadlogaudittable, load_log_key, cccheadertblname, load_strt_dtm, load_end_dtm, "A")
    }

  }

  /**
   * Obtain the JSON records as Input
   */
  def getInput(sqlContext: org.apache.spark.sql.hive.HiveContext) = {
    var inputDF = sqlContext.read.json(Configdbctory.load().getString("json.hdfs.folder"))
    val orderby = Window.partitionBy("lclc_id").orderBy(inputDF("lclc_last_act_dtm").desc)
    inputDF = inputDF.withColumn("rank", rank().over(orderby)).filter("rank=1")
    inputDF = inputDF.selectExpr("lclc_id", "cast(meme_ck AS Decimal(10,0)) meme_ck", "cast(grgr_ck AS Decimal(10,0)) grgr_ck", "cast(sbsb_ck AS Decimal(10,0)) sbsb_ck", "cast(sgsg_ck AS Decimal(10,0)) sgsg_ck", "lclc_cl_type", "lclc_cl_sub_type", "lclc_pre_price_ind", "lclc_cur_sts", "clst_mctr_reas", "cast(clst_seq_no AS Decimal(5,0)) clst_seq_no", "lclc_site", "cast(lclc_last_act_dtm AS timestamp) lclc_last_act_dtm", "cast(lclc_input_dt AS timestamp) lclc_input_dt", "cast(lclc_recd_dt AS timestamp) lclc_recd_dt", "cast(lclc_acpt_dtm AS timestamp) lclc_acpt_dtm", "cast(lclc_paid_dt AS timestamp) lclc_paid_dt", "cast(lclc_next_rev_dt AS timestamp) lclc_next_rev_dt", "cast(lclc_low_svc_dt AS timestamp) lclc_low_svc_dt", "cast(lclc_high_svc_dt AS timestamp) lclc_high_svc_dt", "lclc_id_adj_to", "lclc_id_adj_from", "lclc_id_crte_from", "cspd_cat", "pzap_id", "cscs_id", "cspi_id", "pdpd_id", "mepe_fi", "cast(mepe_pn_entry_dt AS timestamp) mepe_pn_entry_dt", "lclc_cobra_ind", "cast(lclc_me_age AS Decimal(5,0)) lclc_me_age", "meme_rel", "meme_sex", "meme_record_no", "meme_hicn", "nwpe_pfx", "nwpr_pfx", "nwcr_pfx", "pdbc_pfx_nppr", "pdbc_pfx_sedf", "prac_pfx", "pcag_pfx", "mdpc_pfx", "nwnw_id", "agag_id", "lclc_med_assgn_ind", "lclc_pay_pr_ind", "lclc_payee_pr_id", "lclc_rel_info_ind", "lclc_other_bn_ind", "lclc_acd_ind", "lclc_acd_state", "cast(lclc_acd_dt AS timestamp) lclc_acd_dt", "cast(lclc_acd_amt AS Decimal(18,4)) lclc_acd_amt", "cast(lclc_curr_ill_dt AS timestamp) lclc_curr_ill_dt", "cast(lclc_simi_ill_dt AS timestamp) lclc_simi_ill_dt", "prpr_id", "lclc_pr_ss_ein_ind", "lclc_ntwk_ind", "lclc_pcp_ind", "lclc_prpr_id_pcp", "lclc_prpr_id_ref", "lclc_pa_acct_no", "lclc_ext_auth_no", "cast(lclc_pa_paid_amt AS Decimal(18,4)) lclc_pa_paid_amt", "cast(lclc_tot_chg AS Decimal(18,4)) lclc_tot_chg", "cast(lclc_tot_payable AS Decimal(18,4)) lclc_tot_payable", "lclc_drag_or_ind", "cast(lclc_drag_dt AS timestamp) lclc_drag_dt", "lclc_input_meth", "lclc_aiai_eob_ind", "lclc_eob_excd_id", "lclc_batch_id", "lclc_batch_action", "lclc_ce_ind", "lclc_cap_ind", "lclc_ag_source", "pdds_prod_type", "pdds_mctr_bcat", "lclc_micro_id", "cast(lclc_unabl_from_dt AS timestamp) lclc_unabl_from_dt", "cast(lclc_unabl_to_dt AS timestamp) lclc_unabl_to_dt", "cast(lclc_relhp_from_dt AS timestamp) lclc_relhp_from_dt", "cast(lclc_relhp_to_dt AS timestamp) lclc_relhp_to_dt", "lclc_out_lab_ind", "lclc_mecd_resub_no", "prad_type", "lclc_pca_ind", "lclc_ooa_ind", "lclc_ext_ref_ind", "lclc_rad_enc_ind", "lclc_rec_enc_ind", "lclc_cob_eob_ind", "lclc_pap_eob_ind", "lclc_hsa_ind", "lclc_rel_lclc_id", "usus_id", "cast(lclc_lock_token AS Decimal(5,0)) lclc_lock_token", "cast(atxr_source_id AS timestamp) atxr_source_id", "lclc_sec_adjud_nvl")

    inputDF
  }

}
================================================

/*
 * Copyright (c) 2016, abc Inc. All rights reserved.
 * DO NOT ALTER OR REMOVE THIS FILE HEADER.
 *
 */
package com.abc.rdp.rs

import scala.collection.mutable.ListBuffer

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkContext
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.hive.HiveContext
import org.apache.spark.SparkConf

import org.apache.commons.lang3.RandomUtils
import com.abc.hca.util.DateUtil
import com.typesafe.config.Configdbctory
import com.abc.hca.util.EncryptionUtil

/**
 * @author abc
 * @version 1.0
 *
 *  A generic class for boot-strapping the SparkContext for Extract Transform Load implementations
 */

class ETLStrategy {

  def getSparkContext(): SparkContext = {
    ETLStrategy.sparkContext
  }

  def getSQLContext(): SQLContext = {
    new SQLContext(ETLStrategy.sparkContext)
  }

  def getHiveContext(): HiveContext = {
    new HiveContext(ETLStrategy.sparkContext)
  }

  def getHadoopConfiguration: Configuration = {
    ETLStrategy.sparkContext.hadoopConfiguration
  }

  def getAllFilePathsfromHDFSFolder(aHDFSFolderName: String): Array[Path] = {
    val paths = new ListBuffer[Path]()

    try {
      val hdfs = FileSystem.get(getHadoopConfiguration)

      val fileStatusIterator = hdfs.listFiles(new Path(aHDFSFolderName), true);
      while (fileStatusIterator.hasNext) {
        val status = fileStatusIterator.next;
        if (status.isFile) {
          paths += new Path(aHDFSFolderName + "/" + status.getPath.getName)
        }
      }
    } catch {
      case _: Throwable => {
        throw new RuntimeException("dbtal Error while retrieving HDFS file paths")
      }
    }
    return paths.toArray
  }

  def getLoadLogKey: String = {
    LoadLogKeyFetcher.LoadLogKey
  }

  def insertLoadLogTable(hiveContext:HiveContext,loadlogaudittable:String,load_log_key:String,etltblname:String,load_strt_dtm:String,load_end_dtm:String,
      load_mthd_cd:String) = {
    hiveContext.sql("INSERT INTO TABLE " + loadlogaudittable + " SELECT " + load_log_key + ",'" + etltblname + "','" + load_strt_dtm + "','" + load_end_dtm + "','" + load_mthd_cd + "'")
  }
  
  
  
}

object ETLStrategy {
  val sparkContext: SparkContext = new SparkContext()
}

object LoadLogKeyFetcher {
  val LoadLogKey = {
    val currentdateTime = DateUtil.getCurrentDate("yyyyMMddHHmmss")
    currentdateTime.concat(RandomUtils.nextLong(1000L, 9000L).toString)
    
  }

  
    def getMaxLastActionDate: java.sql.Timestamp = {
    MaxLastActionDateFetcher.maxlastActionDate
  }

  def getRowCount(tableName: String):Long = {
   var sqlStatement = "SELECT COUNT(*) FROM " + tableName
   sqlStatement = ("(").concat(sqlStatement).concat(") T")
   
   val dboptions: Map[String, String] = Map("url" -> Configdbctory.load.getString("stecaf.oracledb.dbserverurl"),
      "driver" -> Configdbctory.load.getString("stecaf.oracledb.jdbcdriver"),
      "user" -> Configdbctory.load.getString("stecaf.oracledb.userid"),
      "password" ->EncryptionUtil.instance().decrypt(Configdbctory.load().getString("stecaf.oracledb.password")),
      "dbtable" -> sqlStatement)
    new SQLContext(ETLStrategy.sparkContext).read.format("jdbc").options(dboptions).load.first.getDecimal(0).longValue()
  }
  
}

object MaxLastActionDateFetcher {
  
  val maxlastActionDate: java.sql.Timestamp = {
    val tblname = Configdbctory.load.getString("ccch.db.table.name")
    val whereClause = " WHERE (lclc_cur_sts IN ('02','91','99')) OR (lclc_cur_sts IN ('01','11','15','16') AND (pzap_id = 'EADJ'))"
    val qryMaxRunDte = "SELECT CAST(FROM_UNIXTIME(UNIX_TIMESTAMP(COALESCE(MAX(lclc_last_act_dtm),CAST(0 as TIMESTAMP)),'yyyy-MM-dd HH:mm'), 'yyyy-MM-dd HH:mm') as TIMESTAMP) as max_dt  FROM ".concat(tblname).concat(whereClause)

    val hiveContext = new HiveContext(ETLStrategy.sparkContext)
    val lastActionDF = hiveContext.sql(qryMaxRunDte)

    lastActionDF.first().getTimestamp(0)
  }
}

===============================================

/*
 * Copyright (c) 2016, abc Inc. All rights reserved.
 * DO NOT ALTER OR REMOVE THIS FILE HEADER.
 *
 */

package com.abc.rdp.rs

/**
 *
 * @author T abc
 * @version  1.0
 * 
 * A generic interdbce for Extract Transform Load implementations
 */

trait ImportTrait {

   /**
   * A generic method for importing Data from sources
   */
  def importData {}
  
}
================================================



package com.abc.rdp.rs

import org.apache.commons.lang3.RandomUtils
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.functions.explode
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.functions.rank

import com.abc.hca.util.DateUtil
import com.typesafe.config.Configdbctory
import com.abc.hca.util.EncryptionUtil
import org.apache.spark.sql.SQLContext

/**
 * @author abc
 * @version 1.0
 *
 * Imports the Benefits data
 */

class rsag extends ETLStrategy with ImportTrait {

  override def importData() {
    val currentloadTime = DateUtil.getCurrentDate("yyyyMMddHHmmss")
    val load_dt = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")
    val tblname = Configdbctory.load().getString("hive.rs.db.table.name")

    val load_strt_dtm = load_dt
//    val loadlogaudittable = Configdbctory.load().getString("pgmintgt.audt.load.log.db.table.name")
    val rsTblname = tblname.split("""\.""").last

    val hiveContext = getHiveContext()
    import hiveContext.implicits._

    var oraDF = getSourceRows(hiveContext)
    
    oraDF = oraDF.toDF(oraDF.columns.map(_.toLowerCase): _*)
    
     println("printing lower case oracle columns" + oraDF.show(10))
    
    oraDF = oraDF.select("meme_ck","grgr_ck","sbsb_ck","meme_sfx","meme_rel","meme_id_name","meme_last_name","meme_first_name","meme_mid_init","meme_title","meme_orig_eff_dt","meme_ssn","meme_sex","meme_birth_dt","meme_wrk_phone","meme_wrk_phone_ext","meme_mctr_sts","meme_mctr_lang","meme_record_no","meme_late_enr_ind","meme_marital_status","meme_hicn","meme_medcd_no","meme_dbm_link_id","sbad_type_home","sbad_type_mail","sbad_type_work","meme_last_name_xlow","meme_ccc_start_dt","meme_ccc_end_dt","meme_prex_eff_dt","meme_prx_cred_days","meme_exc_cred_days","meme_mctr_atyp","meme_elig_dt","meme_qualify_dt","meme_new_sig_dt","meme_prbl_ind","meme_prbl_eff_dt","meme_eoi_term_dt","meme_prex_term_dt","meme_prex_limit1","meme_prex_limit2","meme_prex_limit3","mcrl_meme_crel_cd","meme_hist_link_id","meme_cell_phone","meme_health_id","meme_lock_token","atxr_source_id","sys_last_upd_dtm","sys_usus_id","sys_dbuser_id","memm_row_id","meme_mctr_race_nvl","meme_mctr_ethn_nvl","meme_edi_re_code_nvl","meme_edi_re_source_nvl")
    
    println("printing Oracle rows in Dataframe" + oraDF.show(10))

//    oraDF = oraDF.withColumn("load_dt", lit(load_dt))
    
    var hiveDF = hiveContext.sql("SELECT * FROM " + tblname)
    
    hiveDF = hiveDF.toDF(hiveDF.columns.map(_.toLowerCase): _*)
    
    hiveDF = hiveDF.select("meme_ck","grgr_ck","sbsb_ck","meme_sfx","meme_rel","meme_id_name","meme_last_name","meme_first_name","meme_mid_init","meme_title","meme_orig_eff_dt","meme_ssn","meme_sex","meme_birth_dt","meme_wrk_phone","meme_wrk_phone_ext","meme_mctr_sts","meme_mctr_lang","meme_record_no","meme_late_enr_ind","meme_marital_status","meme_hicn","meme_medcd_no","meme_dbm_link_id","sbad_type_home","sbad_type_mail","sbad_type_work","meme_last_name_xlow","meme_ccc_start_dt","meme_ccc_end_dt","meme_prex_eff_dt","meme_prx_cred_days","meme_exc_cred_days","meme_mctr_atyp","meme_elig_dt","meme_qualify_dt","meme_new_sig_dt","meme_prbl_ind","meme_prbl_eff_dt","meme_eoi_term_dt","meme_prex_term_dt","meme_prex_limit1","meme_prex_limit2","meme_prex_limit3","mcrl_meme_crel_cd","meme_hist_link_id","meme_cell_phone","meme_health_id","meme_lock_token","atxr_source_id","sys_last_upd_dtm","sys_usus_id","sys_dbuser_id","memm_row_id","meme_mctr_race_nvl","meme_mctr_ethn_nvl","meme_edi_re_code_nvl","meme_edi_re_source_nvl")
    
    println("printing Hive rows" + hiveDF.show(10))
    
    
    val updateDF = hiveDF.as("hive").join(oraDF.as("oracle"), $"hive.meme_ck" === $"oracle.meme_ck", "inner").select("hive.meme_ck","hive.grgr_ck","hive.sbsb_ck","hive.meme_sfx","hive.meme_rel","hive.meme_id_name","hive.meme_last_name","hive.meme_first_name","hive.meme_mid_init","hive.meme_title","hive.meme_orig_eff_dt","hive.meme_ssn","hive.meme_sex","hive.meme_birth_dt","hive.meme_wrk_phone","hive.meme_wrk_phone_ext","hive.meme_mctr_sts","hive.meme_mctr_lang","hive.meme_record_no","hive.meme_late_enr_ind","hive.meme_marital_status","hive.meme_hicn","hive.meme_medcd_no","hive.meme_dbm_link_id","hive.sbad_type_home","hive.sbad_type_mail","hive.sbad_type_work","hive.meme_last_name_xlow","hive.meme_ccc_start_dt","hive.meme_ccc_end_dt","hive.meme_prex_eff_dt","hive.meme_prx_cred_days","hive.meme_exc_cred_days","hive.meme_mctr_atyp","hive.meme_elig_dt","hive.meme_qualify_dt","hive.meme_new_sig_dt","hive.meme_prbl_ind","hive.meme_prbl_eff_dt","hive.meme_eoi_term_dt","hive.meme_prex_term_dt","hive.meme_prex_limit1","hive.meme_prex_limit2","hive.meme_prex_limit3","hive.mcrl_meme_crel_cd","hive.meme_hist_link_id","hive.meme_cell_phone","hive.meme_health_id","hive.meme_lock_token","hive.atxr_source_id","hive.sys_last_upd_dtm","hive.sys_usus_id","hive.sys_dbuser_id","hive.memm_row_id","hive.meme_mctr_race_nvl","hive.meme_mctr_ethn_nvl","hive.meme_edi_re_code_nvl","hive.meme_edi_re_source_nvl")
    //select("hive.meme_ck","hive.grgr_ck","hive.sbsb_ck","hive.meme_sfx","hive.meme_rel","hive.meme_id_name","hive.meme_last_name","hive.meme_first_name","hive.meme_mid_init","hive.meme_title","hive.meme_orig_eff_dt","hive.meme_ssn","hive.meme_sex","hive.meme_birth_dt","hive.meme_wrk_phone","hive.meme_wrk_phone_ext","hive.meme_mctr_sts","hive.meme_mctr_lang ","hive.meme_record_no","hive.meme_late_enr_ind","hive.meme_marital_status","hive.meme_hicn","hive.meme_medcd_no ","hive.meme_dbm_link_id","hive.sbad_type_home","hive.sbad_type_mail","hive.sbad_type_work","hive.meme_last_name_xlow","hive.meme_ccc_start_dt","hive.meme_ccc_end_dt","hive.meme_prex_eff_dt","hive.meme_prx_cred_days","hive.meme_exc_cred_days","hive.meme_mctr_atyp ","hive.meme_elig_dt","hive.meme_qualify_dt","hive.meme_new_sig_dt","hive.meme_prbl_ind","hive.meme_prbl_eff_dt","hive.meme_eoi_term_dt","hive.meme_prex_term_dt","hive.meme_prex_limit1","hive.meme_prex_limit2","hive.meme_prex_limit3","hive.mcrl_meme_crel_cd","hive.meme_hist_link_id","hive.meme_cell_phone ","hive.meme_health_id","hive.meme_lock_token","hive.atxr_source_id","hive.sys_last_upd_dtm","hive.sys_usus_id","hive.sys_dbuser_id","hive.memm_row_id","hive.meme_mctr_race_nvl","hive.meme_mctr_ethn_nvl","hive.meme_edi_re_code_nvl","hive.meme_edi_re_source_nvl")
    hiveDF = hiveDF.except(updateDF).unionAll(oraDF).repartition(500)

    val newTargetHivefolder = Configdbctory.load().getString("hive.rs.db.table.hdfs.folder").concat(currentloadTime)
    val hdfs = FileSystem.get(getHadoopConfiguration)
    hdfs.mkdirs(new Path(newTargetHivefolder))

    hiveContext.setConf("spark.sql.parquet.compression.codec", "snappy")
    hiveDF.write.mode(SaveMode.Overwrite).parquet(newTargetHivefolder)

    val alterTblSql = String.format("ALTER TABLE %s SET LOCATION \'%s\'", tblname, newTargetHivefolder)
    hiveContext.sql(alterTblSql)
 
  }
  
  def getSourceRows(hiveContext: org.apache.spark.sql.hive.HiveContext) = {
    val rsTbl = Configdbctory.load().getString("stecaf.rs.ora.db.table")
    println("establishing oracle connection ")

//    var rowCount = getRowCount(cdcblicobtblname) 
//     var rowCount = getSourceCount(rsTbl)
    val dboptions2: Map[String, String] = Map("url" -> Configdbctory.load().getString("stecaf.oracledb.dbserverurl"),
      "driver" -> Configdbctory.load().getString("stecaf.oracledb.jdbcdriver"),
      "user" -> Configdbctory.load().getString("stecaf.oracledb.userid"),
      "password" -> EncryptionUtil.instance().decrypt(Configdbctory.load().getString("stecaf.oracledb.password")),
      "dbtable" -> rsTbl,
      "fetchSize" -> "5000")

    var oracleDF = hiveContext.read.format("jdbc").options(dboptions2).load
    oracleDF
  }
//        "partitionColumn" -> "ROW_ID",
//        "lowerBound" -> "1",
//              "upperBound" -> rowCount.toString(),
//      "numPartitions" -> "8",
  
  def getSourceCount(tableName: String):Long = {
   var sqlStatement = "SELECT COUNT(*) FROM " + tableName
   sqlStatement = ("(").concat(sqlStatement).concat(") T")
   
   val dboptions: Map[String, String] = Map("url" -> Configdbctory.load.getString("stecaf.oracledb.dbserverurl"),
      "driver" -> Configdbctory.load.getString("stecaf.oracledb.jdbcdriver"),
      "user" -> Configdbctory.load.getString("stecaf.oracledb.userid"),
      "password" ->EncryptionUtil.instance().decrypt(Configdbctory.load().getString("stecaf.oracledb.password")),
      "dbtable" -> sqlStatement)
    new SQLContext(ETLStrategy.sparkContext).read.format("jdbc").options(dboptions).load.first.getDecimal(0).longValue()
  }


}

=====================================================
/*
 * Copyright (c) 2016, abc Inc. All rights reserved.
 * DO NOT ALTER OR REMOVE THIS FILE HEADER.
 *
 */
package com.abc.rdp.rs

//import com.abc.rdp.rs.rsag



/**
 * @author T abc
 * @version 1.0
 *
 * Main Spark Launcher for PI smialc Integration
 */

object rdrdpiver {

  def main(args: Array[String]) {
    println("Running rdp ETL Integration on " + new java.util.Date)

    //JSON LOAD
    /*var smialcWriter: ImportTrait = new smialcag
    smialcWriter.importData

    smialcWriter = new testag
    smialcWriter.importData

   
   
    

    var smialcWriter: ImportTrait = new rebmeag
    smialcWriter.importData
  }

}
===================================



package com.abc.rdp.rs.cdc

/**
 *
 * @author abc
 * @version 1.0
 *
 * Imports the rs Data from Oracle DB
 */

import com.abc.hca.pi.smialc.bc
import com.typesafe.config.Configdbctory
import com.abc.hca.util.EncryptionUtil
import com.abc.hca.util.DateUtil
import org.apache.commons.lang3.RandomUtils
import org.apache.spark.sql.functions.lit

class BenefitscccDAO extends bc with ReconTrait  {

  /**
   * Obtain the Oracle table records as Input
   */
  override def getSource(hiveContext: org.apache.spark.sql.hive.HiveContext) = {
    val cdcblicobtblname = Configdbctory.load().getString("stecaf.cdcblicob.ora.recon.db.table")

    var rowCount = getRowCount(cdcblicobtblname)
    
//     var rowCount = getSourceCount(cdcblicobtblname)

    val dboptions2: Map[String, String] = Map("url" -> Configdbctory.load().getString("stecaf.oracledb.dbserverurl"),
      "driver" -> Configdbctory.load().getString("stecaf.oracledb.jdbcdriver"),
      "user" -> Configdbctory.load().getString("stecaf.oracledb.userid"),
      "password" -> EncryptionUtil.instance().decrypt(Configdbctory.load().getString("stecaf.oracledb.password")),
      "dbtable" -> cdcblicobtblname,
      "partitionColumn" -> "ROW_ID",
      "lowerBound" -> "1",
      "upperBound" -> rowCount.toString(),
      "numPartitions" -> "8",
      "fetchSize" -> "5000")

    var oracleDF = hiveContext.read.format("jdbc").options(dboptions2).load
    oracleDF
  }

}
===============================================



package com.abc.rdp.rs.cdc

/**
 *
 * @author abc
 * @version 1.0
 *
 * Imports the HongkongCOB Info data from Oracle Database
 */

import com.abc.hca.util.EncryptionUtil
import com.typesafe.config.Configdbctory
import com.abc.hca.pi.smialc.cbInformationag

class cbInformationDAO extends cbInformationag with ReconTrait {

  /**
   * Obtain the Oracle table records as Input
   */
  override def getInput(sqlContext: org.apache.spark.sql.hive.HiveContext) = {
    val clmcobinfoTablename = Configdbctory.load().getString("stecaf.cdcbclcob.ora.recon.db.table")

    var rowCount = getRowCount(clmcobinfoTablename)

    val dboptions2: Map[String, String] = Map("url" -> Configdbctory.load().getString("stecaf.oracledb.dbserverurl"),
      "driver" -> Configdbctory.load().getString("stecaf.oracledb.jdbcdriver"),
      "user" -> Configdbctory.load().getString("stecaf.oracledb.userid"),
      "password" -> EncryptionUtil.instance().decrypt(Configdbctory.load().getString("stecaf.oracledb.password")),
      "dbtable" -> clmcobinfoTablename,
      "partitionColumn" -> "ROW_ID",
      "lowerBound" -> "1",
      "upperBound" -> rowCount.toString(),
      "numPartitions" -> "8",
      "fetchSize" -> "5000")

    var oracleDF = sqlContext.read.format("jdbc").options(dboptions2).load

    oracleDF

  }

}
=======================================================

package com.abc.rdp.rs.cdc

import com.abc.hca.pi.smialc.cccLLLsag
import com.abc.hca.util.EncryptionUtil
import com.typesafe.config.Configdbctory

class cccLLLsDAO extends cccLLLsag with ReconTrait {

  /**
   * Obtain the Oracle table records as Input
   */
  override def getInput(sqlContext: org.apache.spark.sql.hive.HiveContext) = {
    val clnTablename = Configdbctory.load().getString("stecaf.cdml.ora.recon.db.table")

    var rowCount = getRowCount(clnTablename)

    val dboptions2: Map[String, String] = Map("url" -> Configdbctory.load().getString("stecaf.oracledb.dbserverurl"),
      "driver" -> Configdbctory.load().getString("stecaf.oracledb.jdbcdriver"),
      "user" -> Configdbctory.load().getString("stecaf.oracledb.userid"),
      "password" -> EncryptionUtil.instance().decrypt(Configdbctory.load().getString("stecaf.oracledb.password")),
      "dbtable" -> clnTablename,
      "partitionColumn" -> "ROW_ID",
      "lowerBound" -> "1",
      "upperBound" -> rowCount.toString(),
      "numPartitions" -> "12",
      "fetchSize" -> "5000")

    var oracleDF = sqlContext.read.format("jdbc").options(dboptions2).load()
    oracleDF
  }

}
==============================================



package com.abc.rdp.rs.cdc

import com.abc.hca.pi.smialc.smialcag
import com.abc.hca.util.EncryptionUtil
import com.typesafe.config.Configdbctory

/**
 *
 * @author T abc
 * @version 1.0
 *
 * Imports the smialc from stecaf DB
 */

class smialcDAO extends smialcag with ReconTrait {

  /**
   * Obtain the Oracle table records as Input
   */
  override def getInput(sqlContext: org.apache.spark.sql.hive.HiveContext) = {

    val tablename = Configdbctory.load().getString("stecaf.ccch.ora.recon.db.table")
    var rowCount = getRowCount(tablename)

    val dboptions2: Map[String, String] = Map("url" -> Configdbctory.load().getString("stecaf.oracledb.dbserverurl"),
      "driver" -> Configdbctory.load().getString("stecaf.oracledb.jdbcdriver"),
      "user" -> Configdbctory.load().getString("stecaf.oracledb.userid"),
      "password" -> EncryptionUtil.instance().decrypt(Configdbctory.load().getString("stecaf.oracledb.password")),
      "dbtable" -> tablename,
      "partitionColumn" -> "ROW_ID",
      "lowerBound" -> "1",
      "upperBound" -> rowCount.toString(),
      "numPartitions" -> "12",
      "fetchSize" -> "5000")

    var oracleDF = sqlContext.read.format("jdbc").options(dboptions2).load
    oracleDF
  }

}
=======================================
package com.abc.rdp.rs.cdc

import org.apache.spark.sql.hive.HiveContext

import com.abc.hca.pi.smialc.ETLStrategy
import com.typesafe.config.Configdbctory
import org.apache.spark.sql.SQLContext
import com.abc.hca.util.EncryptionUtil

trait ReconTrait {

  /**
   * @author T abc
   * @version 1.0
   *
   * Retrieves the maximum last action date from Hive via Lazy Fetching
   */
  def getMaxLastActionDate: java.sql.Timestamp = {
    MaxLastActionDateFetcher.maxlastActionDate
  }

  def getRowCount(tableName: String):Long = {
   var sqlStatement = "SELECT COUNT(*) FROM " + tableName
   sqlStatement = ("(").concat(sqlStatement).concat(") T")
   
   val dboptions: Map[String, String] = Map("url" -> Configdbctory.load.getString("stecaf.oracledb.dbserverurl"),
      "driver" -> Configdbctory.load.getString("stecaf.oracledb.jdbcdriver"),
      "user" -> Configdbctory.load.getString("stecaf.oracledb.userid"),
      "password" ->EncryptionUtil.instance().decrypt(Configdbctory.load().getString("stecaf.oracledb.password")),
      "dbtable" -> sqlStatement)
    new SQLContext(ETLStrategy.sparkContext).read.format("jdbc").options(dboptions).load.first.getDecimal(0).longValue()
  }
  
}

object MaxLastActionDateFetcher {
  
  val maxlastActionDate: java.sql.Timestamp = {
    val tblname = Configdbctory.load.getString("ccch.db.table.name")
    val whereClause = " WHERE (lclc_cur_sts IN ('02','91','99')) OR (lclc_cur_sts IN ('01','11','15','16') AND (pzap_id = 'EADJ'))"
    val qryMaxRunDte = "SELECT CAST(FROM_UNIXTIME(UNIX_TIMESTAMP(COALESCE(MAX(date_tm),CAST(0 as TIMESTAMP)),'yyyy-MM-dd HH:mm'), 'yyyy-MM-dd HH:mm') as TIMESTAMP) as max_dt  FROM ".concat(tblname).concat(whereClause)

    val hiveContext = new HiveContext(ETLStrategy.sparkContext)
    val lastActionDF = hiveContext.sql(qryMaxRunDte)

    lastActionDF.first().getTimestamp(0)
  }
  
}

================================================

# ORACLE stecaf PROD
#stecaf.oracledb.dbserverurl=jdbc:oracle:thin:@va22plporc006.corp.agp.ads:1558:dbC1H
#stecaf.oracledb.userid=APP_PPHD
#stecaf.oracledb.password=gczH03l1NNrYqehaBMXalOFh9duJucRV
#stecaf.oracledb.jdbcdriver=oracle.jdbc.driver.OracleDriver

stecaf.oracledb.dbserverurl=jdbc:oracle:thin:@va01ddbsdbc002.corp.agp.ads:1559:db
stecaf.oracledb.userid=APP_PPHD
stecaf.oracledb.password=wZ+iUeXGE3DD0xTS5XPnwrnu+9zGxhrY
stecaf.oracledb.jdbcdriver=oracle.jdbc.driver.OracleDriver

stecaf.rs.ora.db.table=stecaf.cm_rs

#*********************************************DEV HADOOP CLUSTER  *************************************#

# TABLE cm_rs
hive.rs.db.table.name=rdp_lab_r1_wh.cm_rs_inbnd
hive.rs.db.table.hdfs.folder=/rdp/INBOUND/cm_rs
============================================

<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
	xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/maven-v4_0_0.xsd">
	<modelVersion>4.0.0</modelVersion>
	<groupId>com.abc.rdp.etl</groupId>
	<artidbctId>rdp-rsETL</artidbctId>
	<version>1.0.0</version>
	<name>rdp rs ETL App</name>
	<description></description>
	<inceptionYear>2017</inceptionYear>
 
	<repositories>
		<repository>
			<id>cloudera</id>
			<url>https://repository.cloudera.com/artidbctory/cloudera-repos/</url>
			<name>Cloudera Repositories</name>
			<snapshots>
				<enabled>dblse</enabled>
			</snapshots>
		</repository>

		<repository>
			<id>central</id>
			<url>http://repo1.maven.org/maven2/</url>
			<releases>
				<enabled>true</enabled>
			</releases>
			<snapshots>
				<enabled>dblse</enabled>
			</snapshots>
		</repository>
	</repositories>

 	<licenses>
		<license>
			<name>abc Proprietary and Confidential</name>
			<url>http://www.abc.com</url>
			<distribution>abc Project repository</distribution>
		</license>
	</licenses>

	<properties>
		<maven.compiler.source>1.8</maven.compiler.source>
		<maven.compiler.target>1.8</maven.compiler.target>
		<encoding>UTF-8</encoding>
		<jasypt.version>1.9.2</jasypt.version>
		<scala.tools.version>2.10</scala.tools.version>
		<scala.version>2.10.5</scala.version>
		<spark.version>1.6.0-cdh5.8.3</spark.version>
	</properties>

	<dependencies>
		<dependency>
			<groupId>org.apache.spark</groupId>
			<artidbctId>spark-core_${scala.tools.version}</artidbctId>
			<version>${spark.version}</version>
			<scope>provided</scope>
		</dependency>

		<dependency>
			<groupId>org.apache.spark</groupId>
			<artidbctId>spark-sql_${scala.tools.version}</artidbctId>
			<version>${spark.version}</version>
			<scope>provided</scope>
		</dependency>

		<dependency>
			<groupId>org.apache.spark</groupId>
			<artidbctId>spark-hive_${scala.tools.version}</artidbctId>
			<version>${spark.version}</version>
			<scope>provided</scope>
		</dependency>

		<dependency>
			<groupId>org.apache.spark</groupId>
			<artidbctId>spark-catalyst_${scala.tools.version}</artidbctId>
			<version>${spark.version}</version>
			<scope>provided</scope>
		</dependency>

		<dependency>
			<groupId>com.typesafe</groupId>
			<artidbctId>config</artidbctId>
			<version>1.3.1</version>
		</dependency>

		<dependency>
			<groupId>joda-time</groupId>
			<artidbctId>joda-time</artidbctId>
			<version>2.9.4</version>
		</dependency>

		<dependency>
			<groupId>commons-beanutils</groupId>
			<artidbctId>commons-beanutils</artidbctId>
			<version>1.9.2</version>
		</dependency>

		<dependency>
			<groupId>commons-codec</groupId>
			<artidbctId>commons-codec</artidbctId>
			<version>1.10</version>
		</dependency>

		<dependency>
			<groupId>oracle.jdbc.driver</groupId>
			<artidbctId>oraclethin</artidbctId>
			<version>11gr2</version>
		</dependency>

		<dependency>
			<groupId>org.jasypt</groupId>
			<artidbctId>jasypt</artidbctId>
			<version>${jasypt.version}</version>
		</dependency>

		<dependency>
			<groupId>org.jasypt</groupId>
			<artidbctId>jasypt-spring31</artidbctId>
			<version>${jasypt.version}</version>
		</dependency>
	</dependencies>

	<build>
		<sourceDirectory>src/main/scala</sourceDirectory>

		<plugins>
			<plugin>
				<groupId>net.alchim31.maven</groupId>
				<artidbctId>scala-maven-plugin</artidbctId>
				<version>3.2.2</version>
				<executions>
					<execution>
						<goals>
							<goal>compile</goal>
							<goal>testCompile</goal>
						</goals>
						<configuration>
							<args>
								<arg>-dependencyfile</arg>
								<arg>${project.build.directory}/.scala_dependencies</arg>
							</args>
						</configuration>
					</execution>
				</executions>
			</plugin>

			<plugin>
				<groupId>org.codehaus.mojo</groupId>
				<artidbctId>exec-maven-plugin</artidbctId>
				<version>1.5.0</version>
				<configuration>
					<mainClass>com.abc.rdp.rs.rdrdpiver</mainClass>
				</configuration>
			</plugin>

			<plugin>
				<groupId>org.apache.maven.plugins</groupId>
				<artidbctId>maven-shade-plugin</artidbctId>
				<version>2.4.3</version>
				<configuration>
				</configuration>

				<executions>
					<execution>
						<phase>package</phase>
						<goals>
							<goal>shade</goal>
						</goals>
						<configuration>
							<relocations>
								<relocation>
									<pattern>org.apache.commons.beanutils</pattern>
									<shadedPattern>com.abc.rs.etl.util</shadedPattern>
								</relocation>
							</relocations>
							<transformers>
								<transformer
									implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
									<mainClass>com.abc.rdp.rs.rdrdpiver</mainClass>
								</transformer>
							</transformers>
						</configuration>
					</execution>
				</executions>
			</plugin>
		</plugins>
	</build>
</project>
=======================================

HM
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
	<modelVersion>4.0.0</modelVersion>
	<groupId>abc</groupId>
	<artifactId>HM</artifactId>
	<version>0.0.1-SNAPSHOT</version>
	<name>HM</name>
	<build>
		<sourceDirectory>src/main/scala</sourceDirectory>
		<testSourceDirectory>src/test/scala</testSourceDirectory>

		<plugins>
			<!-- mixed scala/java compile -->
			<plugin>
				<groupId>net.alchim31.maven</groupId>
				<artifactId>scala-maven-plugin</artifactId>
				<version>3.2.2</version>
				<executions>
					<execution>
						<id>compile</id>
						<goals>
							<goal>compile</goal>
						</goals>
						<phase>compile</phase>
					</execution>
					<execution>
						<id>test-compile</id>
						<goals>
							<goal>testCompile</goal>
						</goals>
						<phase>test-compile</phase>
					</execution>
					<execution>
						<phase>process-resources</phase>
						<goals>
							<goal>compile</goal>
						</goals>
					</execution>
				</executions>
			</plugin>
			<plugin>
				<artifactId>maven-compiler-plugin</artifactId>
				<configuration>
					<source>1.8</source>
					<target>1.8</target>
				</configuration>
			</plugin>
			<!-- for fatjar -->
	<!--		<plugin>
				<groupId>org.apache.maven.plugins</groupId>
				<artifactId>maven-assembly-plugin</artifactId>
				<version>3.1.0</version>
				<configuration>
					<descriptorRefs>
						<descriptorRef>jar-with-dependencies</descriptorRef>
					</descriptorRefs>
					<finalName>HM-0.0.1-SNAPSHOT</finalName>
					<appendAssemblyId>false</appendAssemblyId>
				</configuration>
				<executions>
					<execution>
						<id>assemble-all</id>
						<phase>package</phase>
						<goals>
							<goal>single</goal>
						</goals>
					</execution>
				</executions>
			</plugin> 
			<plugin>
				<groupId>org.apache.maven.plugins</groupId>
				<artifactId>maven-jar-plugin</artifactId>
				<configuration>
					<archive>
						<manifest>
							<addClasspath>true</addClasspath>
							<mainClass>fully.qualified.MainClass</mainClass>
						</manifest>
					</archive>
				</configuration> 
			</plugin> -->
			<plugin>
				<groupId>org.apache.maven.plugins</groupId>
				<artifactId>maven-jar-plugin</artifactId>
				<version>3.1.0</version>
				<configuration>
					<excludes>
						<exclude>**/*.properties</exclude>
					</excludes>
					<archive>
						<manifest>
							<addClasspath>true</addClasspath>
							<classpathPrefix>lib/</classpathPrefix>
							<mainClass>com.org.abc.HM</mainClass>
						</manifest>
						<manifestEntries>
							<Class-Path>../config/ss-hive-to-mongo/</Class-Path>
						</manifestEntries>
					</archive>
				</configuration>
			</plugin>
				<plugin>
				<groupId>org.apache.maven.plugins</groupId>
				<artifactId>maven-dependency-plugin</artifactId>
				<version>3.1.0</version>
				<executions>
					<execution>
						<id>copy-dependencies</id>
						<phase>prepare-package</phase>
						<goals>
							<goal>copy-dependencies</goal>
						</goals>
						<configuration>
							<outputDirectory>${project.build.directory}/lib</outputDirectory>
							<overWriteReleases>false</overWriteReleases>
							<overWriteSnapshots>false</overWriteSnapshots>
							<overWriteIfNewer>true</overWriteIfNewer>
						</configuration>
					</execution>
				</executions>
			</plugin>
			
		</plugins>
	</build>
	<dependencies>
		<dependency>
			<groupId>org.apache.spark</groupId>
			<artifactId>spark-core_2.11</artifactId>
			<version>2.3.0</version>
			<scope>provided</scope>
		</dependency>
		<dependency>
			<groupId>org.apache.spark</groupId>
			<artifactId>spark-sql_2.11</artifactId>
			<version>2.3.0</version>
			<scope>provided</scope>
		</dependency>
		<dependency>
			<groupId>org.mongodb.spark</groupId>
			<artifactId>mongo-spark-connector_2.11</artifactId>
			<version>2.2.1</version>
		</dependency>
		<dependency>
			<groupId>org.apache.spark</groupId>
			<artifactId>spark-hive_2.11</artifactId>
			<version>2.3.0</version>
		</dependency>
		<dependency>
			<groupId>com.typesafe</groupId>
			<artifactId>config</artifactId>
			<version>1.3.3</version>
		</dependency>
	</dependencies>
</project>
==============================
<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
	xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
	<modelVersion>4.0.0</modelVersion>

	<groupId>abc</groupId>
	<artifactId>DataEngine</artifactId>
	<version>0.0.1-SNAPSHOT</version>
	<packaging>jar</packaging>

	<name>DataEngine</name>
	<url>http://maven.apache.org</url>

	<properties>
		<project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
		<project.reporting.outputEncoding>UTF-8</project.reporting.outputEncoding>
		<java.version>1.8</java.version>
	</properties>

	<build>
		<plugins>
			<plugin>
				<groupId>org.apache.maven.plugins</groupId>
				<artifactId>maven-compiler-plugin</artifactId>
				<version>3.7.0</version>
				<configuration>
					<source>${java.version}</source>
					<target>${java.version}</target>
				</configuration>
			</plugin>
			<plugin>
				<groupId>org.apache.maven.plugins</groupId>
				<artifactId>maven-dependency-plugin</artifactId>
				<version>3.1.0</version>
				<executions>
					<execution>
						<id>copy-dependencies</id>
						<phase>prepare-package</phase>
						<goals>
							<goal>copy-dependencies</goal>
						</goals>
						<configuration>
							<outputDirectory>${project.build.directory}/lib</outputDirectory>
							<overWriteReleases>false</overWriteReleases>
							<overWriteSnapshots>false</overWriteSnapshots>
							<overWriteIfNewer>true</overWriteIfNewer>
						</configuration>
					</execution>
				</executions>
			</plugin>
			<plugin>
				<groupId>org.apache.maven.plugins</groupId>
				<artifactId>maven-jar-plugin</artifactId>
				<version>3.1.0</version>
				<configuration>
					<excludes>
						<exclude>**/*.properties</exclude>
						<exclude>**/*.sh</exclude>
					</excludes>
					<archive>
						<manifest>
							<addClasspath>true</addClasspath>
							<classpathPrefix>lib/</classpathPrefix>
							<mainClass>abc.engine.get.App</mainClass>
						</manifest>
						<manifestEntries>
							<Class-Path>../config/ss-data-engine/</Class-Path>
						</manifestEntries>
					</archive>
				</configuration>
			</plugin>
			<plugin>
				<groupId>org.apache.maven.plugins</groupId>
				<artifactId>maven-resources-plugin</artifactId>
				<version>3.0.2</version>
				<executions>
					<execution>
						<id>copy-resources</id>
						<phase>install</phase>
						<goals>
							<goal>copy-resources</goal>
						</goals>
						<configuration>
							<outputDirectory>${basedir}/target/config/ss-data-engine/</outputDirectory>
							<resources>
								<resource>
									<directory>src/main/resources</directory>
									<includes>
										<include>**/*.properties</include>
										<include>**/*.sh</include>
									</includes>
								</resource>
							</resources>
						</configuration>
					</execution>
				</executions>
			</plugin>
		</plugins>
	</build>

	<dependencies>
		<dependency>
			<groupId>org.junit.jupiter</groupId>
			<artifactId>junit-jupiter-api</artifactId>
			<version>5.2.0</version>
		</dependency>
		<dependency>
			<groupId>org.apache.commons</groupId>
			<artifactId>commons-lang3</artifactId>
			<version>3.7</version>
		</dependency>
		<dependency>
			<groupId>org.apache.httpcomponents</groupId>
			<artifactId>httpclient</artifactId>
			<version>4.3.6</version>
		</dependency>
		<dependency>
			<groupId>org.mongodb</groupId>
			<artifactId>mongo-java-driver</artifactId>
			<version>3.6.3</version>
		</dependency>
		<dependency>
			<groupId>org.mongojack</groupId>
			<artifactId>mongojack</artifactId>
			<version>2.8.2</version>
		</dependency>

	</dependencies>
</project>

========================================
June-29:

package com.org.abc

import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.Row
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.SparkSession

import com.mongodb.spark._
import com.mongodb.spark.MongoSpark
import com.mongodb.spark.config._
import com.mongodb.spark.config.ReadConfig
import com.mongodb.spark.config.WriteConfig
import com.mongodb.spark.sql._
import com.typesafe.config.ConfigFactory
import org.apache.spark.sql.functions._
import jodd.typeconverter.Convert
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import com.util.abc._
import org.apache.spark.SparkConf
//import org.apache.spark.sql.hive.HiveContext
import org.apache.hadoop.io.compress.CompressionCodec
import org.apache.hadoop.fs.{ FileSystem, FileUtil, Path }
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.hive.HiveContext
import java.sql.Date
import org.apache.spark.sql.functions.countDistinct

 

object HM {
  def main(args: Array[String]): Unit = {

    val spark: SparkSession = getSparkContext()
    val sqlcontext = spark.sqlContext
    val sparkContext = spark.sparkContext

    val currentloaddate = DateUtil.getCurrentDate("yyyyMMdd")

    val mongoSqlContext = SQLContext.getOrCreate(sparkContext)
    import mongoSqlContext.implicits._

    val mongohostUrl = ConfigFactory.load().getString("host_url")
    println("Printing mongohostUrl value => " + mongohostUrl)

    val mongodatabase = ConfigFactory.load().getString("mongodatabase")
    println("Printing mongodatabase value => " + mongodatabase)

    val auditTableName = ConfigFactory.load().getString("hive.mr.db.audit.table")

    val job_configuration = ConfigFactory.load().getString("job_config")
    println("Printing job_configuration value => " + job_configuration)

    val load_start_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

    val readConfig = ReadConfig(Map("uri" -> mongohostUrl, "mongodatabase" -> mongodatabase, "collection" -> job_configuration))

    var mongoConfig = MongoSpark.load(sparkContext, readConfig)
    println("Printing mongoConfig value => " + mongoConfig)

    val jobName = if (args.length > 0) args(0) else "mr_details"
    println("Printing Job Name value => " + jobName)

    var mongoFilterConfig = mongoConfig.filter(doc => doc.getString("job_name") == jobName)
    println("printing mongoFilterConfig value => " + mongoFilterConfig)
    println(mongoFilterConfig.count)

    println("hive_query => " + mongoFilterConfig.first.getString("hive_query"))
    println("collection_name => " + mongoFilterConfig.first.getString("collection_name"))

    var sourceCollection = mongoFilterConfig.first.getString("collection_name")
    println("sourceCollection:" + sourceCollection)

    var maxDtQuery = mongoFilterConfig.first.getString("hive_maxquery")
    println("Printing maxDtQuery value => " + maxDtQuery)

    var sourceTableName = maxDtQuery.split("""\ """).last
    println("Printing sourceTableName value => " + sourceTableName)

    var maxLoadDt = sqlcontext.sql(maxDtQuery)
    println("Printing maxLoadDt value => " + maxLoadDt)

    var maxLoadIngestionDt: String = maxLoadDt.first().getString(0)
    println("Printing max LoadIngestionDt value => " + maxLoadIngestionDt)

    if (args.length > 1 && args(1).equals("hist")) {

      var histArgument: String = args(1)
      println("Printing histArgument value => " + histArgument)

      var histQry = mongoFilterConfig.first.getString("hive_query")
      println("Printing hiveQry value => " + histQry)

      var finalHistQry = histQry.concat(") tbl1 where tbl1.rnum = 1 and tbl1.loadingstnid is not null")

      var hiveDf = sqlcontext.sql(finalHistQry)
      println("Printing hiveDf value => " + hiveDf.show(5))

      var hiveCount: Int = hiveDf.count().intValue()
      println("Printing hiveCount value => " + hiveCount)

      var mongoCollection = mongoFilterConfig.first.getString("collection_name")
      var db = mongoFilterConfig.first().getString("database")

      println("mongo collection => " + mongoCollection)
      println("mongo mongodatabase => " + db)

      if (!mongoCollection.isEmpty()) {
        val writeConfig = WriteConfig(Map(
          "uri" -> mongohostUrl,
          "mongodatabase" -> db, "collection" -> mongoCollection))
        MongoSpark.save(hiveDf, writeConfig)
      } else {
        println("Collection is empty")
      }

      var readAudit = ReadConfig(Map("uri" -> mongohostUrl, "mongodatabase" -> db, "collection" -> mongoCollection))
      var mongoDf = mongoSqlContext.loadFromMongoDB(readAudit)
      println("Printing the dataframe read " + mongoDf.show(10))

      var mongoCount: Int = mongoDf.count().intValue()
      println("Printing the mongo count " + mongoCount)

      var hiveMongoDiff: Long = hiveCount - mongoCount
      println("Printing hiveMongoDiff value =>"  + hiveMongoDiff)

      if (hiveMongoDiff > 0) {

        var hiveDfKey = hiveDf.select($"_id")

        println("Printing hiveDfKey " + hiveDfKey.show(10))

        var mongoDfKey = mongoDf.select($"_id")

        println("Printing mongoDfKey " + mongoDfKey.show(10))

        var rjctrecordsDF = hiveDfKey.except(mongoDfKey)

        rjctrecordsDF = rjctrecordsDF.withColumn("load_ingstn_id", lit(maxLoadIngestionDt)).withColumn("load_dt", lit(currentloaddate))
        println("Printing rejectedrecords " + rjctrecordsDF.show())

        rjctrecordsDF = rjctrecordsDF.repartition(1)

        /*
				 * Audit Table to track the Processed records and record those Ids in Reject Table for historical load
 				*/
        
        val auditTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var rejectTable = sourceTableName.concat("_rjct")

        sqlcontext.setConf("hive.exec.dynamic.partition", "true")
        sqlcontext.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
        rjctrecordsDF.write.mode(SaveMode.Overwrite).insertInto(rejectTable)

        var maxloadid = sqlcontext.sql(" select max(btch_load_id) from " + auditTable)
        var load_id = maxloadid.first().getString(0)
        println("Printing load_id value => " + load_id)

        var maxloadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("Printing maxloadid1 step1 value => " + maxloadid1)
        maxloadid1 = maxloadid1 + 1
        println("Printing maxloadid1 step2 value => " + maxloadid1)
        var maxloadid2 = maxloadid1
        println("Printing maxloadid value => " + maxloadid2)

        val jobname: String = "hm"
        var jobsts: String = "Unprocessed Records"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

        sqlcontext.sql("INSERT INTO " + auditTable + " SELECT '" + maxloadid2 + "','" + jobname + "','" + sourceTableName + "','" + db.concat(".") concat (mongoCollection) + "','" + load_start_dtm + "','" + load_end_dtm + "', ' " + hiveCount + " ' , ' " + mongoCount + " ' , ' " + hiveMongoDiff + " ' ,'" + jobsts + "'")

      } else {
        
       /*
				 * Audit Table to track the Unprocessed records and record those Ids in Reject Table for historical load
 				*/
        
        val auditTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var maxloadid = sqlcontext.sql(" select max(btch_load_id) from " + auditTable)
        var load_id = maxloadid.first().getString(0)
        println("Printing load_id value => " + load_id)

        var maxloadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("printing maxloadid1 step1 value => " + maxloadid1)
        maxloadid1 = maxloadid1 + 1
        println("printing maxloadid1 step2 value => " + maxloadid1)
        var maxloadid2 = maxloadid1
        println("printing maxloadid value => " + maxloadid2)

        val jobname: String = "hm"
        var jobsts: String = "Processed Records"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

        sqlcontext.sql("INSERT INTO " + auditTable + " SELECT '" + maxloadid2 + "','" + jobname + "','" + sourceTableName + "','" + db.concat(".") concat (mongoCollection) + "','" + load_start_dtm + "','" + load_end_dtm + "', ' " + hiveCount + " ' , ' " + mongoCount + " ' , ' " + hiveMongoDiff + " ' ,'" + jobsts + "'")

      }
    } else {

      val loadIngestionDt = if (args.length > 1) args(1) else maxLoadIngestionDt
      println("Printing loadIngestionDt value => " + loadIngestionDt)

      var hiveQry = mongoFilterConfig.first.getString("hive_query")
      println("Printing hiveQry value => " + hiveQry)

      var hiveIncrDf = sqlcontext.sql(hiveQry.concat(" where load_ingstn_id=").concat("'").concat(loadIngestionDt).concat("') tbl1 where tbl1.rnum = 1 and tbl1.loadingstnid is not null"))
      println("Printing hiveDf value => " + hiveIncrDf.show())

      var hiveCount: Int = hiveIncrDf.count().intValue()
      println("Printing hiveCount value => " + hiveCount)

      val mongoCollection = mongoFilterConfig.first.getString("collection_name")
      val db = mongoFilterConfig.first.getString("database")
      if (!mongoCollection.isEmpty()) {
        val writeConfig = WriteConfig(Map(
          "uri" -> mongohostUrl,
          "mongodatabase" -> db, "collection" -> mongoCollection))
        MongoSpark.save(hiveIncrDf, writeConfig)
      } else {
        println("Collection is empty")
      }

      println("mongo collection=> " + mongoCollection)
      println("mongo mongodatabase=> " + db)

      val readAudit = ReadConfig(Map("uri" -> mongohostUrl, "mongodatabase" -> db, "collection" -> mongoCollection))

      var dfAudit = mongoSqlContext.loadFromMongoDB(readAudit)

      println("Printing the dataframe read " + dfAudit.show(10))

      var mongoIncrDf = dfAudit.filter($"loadingstnid".contains(loadIngestionDt))
      println("Printing the mongo dataframe " + mongoIncrDf)

      var mongoCount: Int = dfAudit.filter($"loadingstnid".contains(loadIngestionDt)).count().intValue()
      println("Printing the mongo count " + mongoCount)

      var hiveMongoDiff: Int = hiveCount - mongoCount
      println("Printing hiveMongoDiff value => " + hiveMongoDiff)

      if (hiveMongoDiff > 0) {

        var hiveincrDfKey = hiveIncrDf.select($"_id")
        var mongoIncrDfkey = mongoIncrDf.select($"_id")

        var rjctrecordsDF = hiveincrDfKey.except(mongoIncrDfkey)

        rjctrecordsDF = rjctrecordsDF.withColumn("load_ingstn_id", lit(maxLoadIngestionDt)).withColumn("load_dt", lit(currentloaddate))

        println("Printing rejectedrecords " + rjctrecordsDF.show())

        rjctrecordsDF = rjctrecordsDF.repartition(1)

        /*
				 * Audit Table to track the Unprocessed records and record those Ids in Reject Table for Incremental load
 				*/
        
        val auditHiveTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var rejectTable = sourceTableName.concat("_rjct")

        sqlcontext.setConf("spark.sql.parquet.compression.codec", "snappy")
        sqlcontext.setConf("hive.exec.dynamic.partition", "true")
        sqlcontext.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
        rjctrecordsDF.write.mode(SaveMode.Overwrite).insertInto(rejectTable)

        var maxloadid = sqlcontext.sql("select max(btch_load_id) from " + auditHiveTable)
        var load_id = maxloadid.first().getString(0)
        println("Printing load_id value => " + load_id)

        var maxloadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("Printing maxloadid1 step1 value => " + maxloadid1)

        maxloadid1 = maxloadid1 + 1
        println("Printing maxloadid1 step2 value => " + maxloadid1)
        var maxloadid2 = maxloadid1
        println("Printing maxloadid value => " + maxloadid2)

        val jobname: String = "hm"
        var jobsts: String = "Unprocessed Records"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

        sqlcontext.sql("INSERT INTO " + auditHiveTable + " SELECT '" + maxloadid2 + "','" + jobname + "','" + sourceTableName + "','" + db.concat(".") concat (mongoCollection) + "','" + load_start_dtm + "','" + load_end_dtm + "', ' " + hiveCount + " ' , ' " + mongoCount + " ' , ' " + hiveMongoDiff + " ' ,'" + jobsts + "'")
      } else {

        /*
				 * Audit Table to track the Processed records and record those Ids in Reject Table for Incremental load
 				*/
        val auditTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var loadidDf = sqlcontext.sql("select max(btch_load_id) from " + auditTable)
        var load_id = loadidDf.first().getString(0)
        println("Printing load_id value => " + load_id)

        var maxloadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("Printing maxloadid1 step1 value => " + maxloadid1)
        maxloadid1 = maxloadid1 + 1
        println("Printing maxloadid1 step2 value => " + maxloadid1)

        var maxloadid2 = maxloadid1
        println("Printing maxloadid2 value => " + maxloadid2)

        val jobname: String = "hm"
        var jobsts: String = "Processed Records"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

        sqlcontext.sql("INSERT INTO " + auditTable + " SELECT '" + maxloadid2 + "','" + jobname + "','" + sourceTableName + "','" + db.concat(".") concat (mongoCollection) + "','" + load_start_dtm + "','" + load_end_dtm + "', ' " + hiveCount + " ' , ' " + mongoCount + " ' , ' " + hiveMongoDiff + " ' ,'" + jobsts + "'")
      }

    }

  }
  
   /*
	  * Spark SqlContext Configuration
 	  */
  def getSparkContext(): SparkSession = {
    val mongohostUrl = ConfigFactory.load().getString("host_url")
    println("Printing mongohostUrl " + mongohostUrl)

    val hiveMetastore = ConfigFactory.load().getString("hive_metastore_url")
    println("Printing hiveMetastore " + hiveMetastore)
    val spark = SparkSession.builder().enableHiveSupport()
      .master("yarn")
      //  .master("local")
      .appName("MongoSparkConnector")
      .config("spark.mongodb.input.uri", mongohostUrl)
      .config("spark.mongodb.output.uri", mongohostUrl)
      .config("hive.metastore.uris", hiveMetastore)
      .getOrCreate()
    spark
  }

  object ReadHive {
    val sparkContext: SparkContext = new SparkContext()
  }

  def getHadoopConfiguration: Configuration = {
    ReadHive.sparkContext.hadoopConfiguration
  }

}  
      
==========================================

old_code

package com.org.abc

import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.Row
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.SparkSession

import com.mongodb.spark._
import com.mongodb.spark.MongoSpark
import com.mongodb.spark.config._
import com.mongodb.spark.config.ReadConfig
import com.mongodb.spark.config.WriteConfig
import com.mongodb.spark.sql._
import com.typesafe.config.ConfigFactory
import org.apache.spark.sql.functions._
import jodd.typeconverter.Convert
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import com.util.abc._
import org.apache.spark.SparkConf
//import org.apache.spark.sql.hive.HiveContext
import org.apache.hadoop.io.compress.CompressionCodec
import org.apache.hadoop.fs.{ FileSystem, FileUtil, Path }
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.hive.HiveContext
import java.sql.Date

/**
 * @author  Shaik
 * @version 1.0
 *
 * Hive to Mongo Ingestion Process class
 */

object HM extends ImportTrait {
  def main(args: Array[String]): Unit = {

    val spark: SparkSession = getSparkContext()
    val sqlcontext = spark.sqlContext
    val sparkContext = spark.sparkContext

    val currentloadTime = DateUtil.getCurrentDate("yyyyMMdd")

    val mongoSqlContext = SQLContext.getOrCreate(sparkContext)
    import mongoSqlContext.implicits._

    val hostUrl = ConfigFactory.load().getString("host_url")
    println(" printing hostUrl " + hostUrl)

    val database = ConfigFactory.load().getString("database")
    println(" printing database value " + database)

    val auditTablename = ConfigFactory.load().getString("hive.mr.db.audit.table")

    val job_configuration = ConfigFactory.load().getString("job_config")
    println(" printing job_configuration value " + job_configuration)

    val load_start_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

    val readConfig = ReadConfig(Map("uri" -> hostUrl, "database" -> database, "collection" -> job_configuration))

    // val readConfig = ReadConfig(Map("uri" -> "mongodb://srcdssrw:%40nthemDssrw@va33dlvmdb001.wellpoint.com:37043/ss?authSource=ss", "database" -> "ss", "collection" -> "spark_job_config"))

    var customRdd = MongoSpark.load(sparkContext, readConfig)
    println(" printing customRdd value " + customRdd)

    val jobName = if (args.length > 0) args(0) else "mr_details"
    println("Job Name::" + jobName)

    var filteredRdd = customRdd.filter(doc => doc.getString("job_name") == jobName)
    println("printing filteredRdd value " + filteredRdd)
    //  println(filteredRdd.count)

    println("hive_query::" + filteredRdd.first.getString("hive_query"))
    println("collection_name::" + filteredRdd.first.getString("collection_name"))

    var sourceCollection = filteredRdd.first.getString("collection_name")
    println("sourceCollection:" + sourceCollection)

    var maxDtQuery = filteredRdd.first.getString("hive_maxquery")
    println(" printing maxDtQuery value " + maxDtQuery)

    var Sourcetablename = maxDtQuery.split("""\ """).last
    //Sourcetablename = Sourcetablename.split(""".""").last
    println(" printing Sourcetablename value " + Sourcetablename)

    var maxloadDt = sqlcontext.sql(maxDtQuery)
    println(" printing maxloadDt value " + maxloadDt)

    var maxLoadIngestionDt: String = maxloadDt.first().getString(0)
    println(" printing max LoadIngestionDt value " + maxLoadIngestionDt)

    if (args.length > 1 && args(1).equals("hist")) {
      var secondArgmt: String = args(1)
      println(" printing secondArgmt value::" + secondArgmt)

      var queries = filteredRdd.first.getString("hive_query")
      println(" printing queries value " + queries)

      var partitionDF = sqlcontext.sql(queries.concat(" LIMIT 30"))
      println(" printing partitionDF value " + partitionDF.show())

      var hiveCount: Int = partitionDF.count().intValue()
      println(" printing hiveCount value " + hiveCount)

      var collectionName = filteredRdd.first.getString("collection_name")
      var db = filteredRdd.first.getString("database")

      println("mongo collection::" + collectionName)
      println("mongo database::" + db)

      if (!collectionName.isEmpty()) {
        val writeConfig = WriteConfig(Map(
          "uri" -> hostUrl,
          "database" -> db, "collection" -> collectionName))
        MongoSpark.save(partitionDF, writeConfig)
      } else {
        println("Collection is empty")
      }

      var readaudit = ReadConfig(Map("uri" -> hostUrl, "database" -> db, "collection" -> collectionName))
      var mongoDF = mongoSqlContext.loadFromMongoDB(readaudit)
      println("printing the dataframe read " + mongoDF.show(10))

      // var mongoDF = dfAudit.filter($"loadingstnid".contains(loadIngestionDt))
      // println("printing the mongo dataframe " + mongoDF)

      var mongoCount: Int = mongoDF.count().intValue()
      println("printing the mongo count " + mongoCount)

      var hiveMongoDiff: Int = hiveCount - mongoCount
      println("printing hiveMongoDiff value " + hiveMongoDiff)

      if (hiveMongoDiff > 0) {

        var inputDF = partitionDF.as("hive").join(mongoDF.as("mongofeed"), $"hive._id" === $"mongofeed._id", "inner").select("hive.*")
        var rjctrecordsDF = partitionDF.except(inputDF).repartition(10)
        println(" printing rejectedrecords " + rjctrecordsDF.show())
        rjctrecordsDF = rjctrecordsDF.drop(rjctrecordsDF.col("_id"))
        rjctrecordsDF = rjctrecordsDF.repartition(1)
        val auditTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var rejectTable = Sourcetablename.concat("_rjct")

        sqlcontext.setConf("hive.exec.dynamic.partition", "true")
        sqlcontext.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
        rjctrecordsDF.write.mode(SaveMode.Overwrite).insertInto(rejectTable)

        var maxloadID = sqlcontext.sql(" select max(btch_load_id) from " + auditTable)
        var load_id = maxloadID.first().getString(0)
        println(" printing load_id value " + load_id)

        //    val a = if (i == 1) x else y
        var maxLoadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("printing maxLoadid1 step1 value " + maxLoadid1)
        maxLoadid1 = maxLoadid1 + 1
        println("printing maxLoadid1 step2 value " + maxLoadid1)
        var maxLoadid = maxLoadid1
        println("printing maxLoadid value " + maxLoadid)

        val jobname: String = "hm"
        var jobsts: String = "Unprocessed Records"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")
        sqlcontext.sql("INSERT INTO " + auditTable + " SELECT '" + maxLoadid + "','" + jobname + "','" + Sourcetablename + "','" + db.concat(".") concat (collectionName) + "','" + load_start_dtm + "','" + load_end_dtm + "','" + hiveCount + "','" + mongoCount + "','" + hiveMongoDiff + "','" + jobsts + "'")

      }
    } else {

      val loadIngestionDt = if (args.length > 1) args(1) else maxLoadIngestionDt
      println(" printing loadIngestionDt value::" + loadIngestionDt)

      val queries = filteredRdd.first.getString("hive_query")
      println(" printing queries value " + queries)

      val partitionDF = sqlcontext.sql(queries.concat(" where load_ingstn_id=").concat("'").concat(loadIngestionDt).concat("' LIMIT 20"))
      println(" printing partitionDF value " + partitionDF.show())

      var hiveCount: Int = partitionDF.count().intValue()
      println(" printing hiveCount value " + hiveCount)

      val collectionName = filteredRdd.first.getString("collection_name")
      val db = filteredRdd.first.getString("database")
      if (!collectionName.isEmpty()) {
        val writeConfig = WriteConfig(Map(
          "uri" -> hostUrl,
          "database" -> db, "collection" -> collectionName))
        MongoSpark.save(partitionDF, writeConfig)
      } else {
        println("Collection is empty")
      }

      println("mongo collection::" + collectionName)
      println("mongo database::" + db)

      val readaudit = ReadConfig(Map("uri" -> hostUrl, "database" -> db, "collection" -> collectionName))

      var dfAudit = mongoSqlContext.loadFromMongoDB(readaudit)

      println("printing the dataframe read " + dfAudit.show(10))

      var mongoDF = dfAudit.filter($"loadingstnid".contains(loadIngestionDt))
      println("printing the mongo dataframe " + mongoDF)

      var mongoCount: Int = dfAudit.filter($"loadingstnid".contains(loadIngestionDt)).count().intValue()
      println("printing the mongo count " + mongoCount)

      var hiveMongoDiff: Int = hiveCount - mongoCount
      println("printing hiveMongoDiff value " + hiveMongoDiff)

      if (hiveMongoDiff > 0) {

        var inputDF = partitionDF.as("hive").join(mongoDF.as("mongofeed"), $"hive._id" === $"mongofeed._id", "inner").select("hive.*")
        var rjctrecordsDF = partitionDF.except(inputDF).repartition(1)

        println(" printing rejectedrecords " + rjctrecordsDF.show())

        rjctrecordsDF = rjctrecordsDF.drop(rjctrecordsDF.col("_id"))

        rjctrecordsDF = rjctrecordsDF.repartition(1)

        val auditTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var rejectTable = Sourcetablename.concat("_rjct")

        //sqlcontext.setConf("spark.sql.parquet.compression.codec", "snappy")
        sqlcontext.setConf("hive.exec.dynamic.partition", "true")
        sqlcontext.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
        rjctrecordsDF.write.mode(SaveMode.Overwrite).insertInto(rejectTable)

        var maxloadID = sqlcontext.sql(" select max(btch_load_id) from " + auditTable)
        var load_id = maxloadID.first().getString(0)
        println(" printing load_id value " + load_id)

        //    val a = if (i == 1) x else y
        var maxLoadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("printing maxLoadid1 step1 value " + maxLoadid1)

        maxLoadid1 = maxLoadid1 + 1
        println("printing maxLoadid1 step2 value " + maxLoadid1)
        var maxLoadid = maxLoadid1
        println("printing maxLoadid value " + maxLoadid)

        val jobname: String = "hm"
        var jobsts: String = "Unprocessed Records"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

        sqlcontext.sql("INSERT INTO " + auditTable + " SELECT '" + maxLoadid + "','" + jobname + "','" + Sourcetablename + "','" + db.concat(".") concat (collectionName) + "','" + load_start_dtm + "','" + load_end_dtm + "','" + hiveCount + "','" + mongoCount + "','" + hiveMongoDiff + "','" + jobsts + "'")
      } else {

        val auditTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var loadIDDF = sqlcontext.sql("select max(btch_load_id) from " + auditTable)
        var load_id = loadIDDF.first().getString(0)
        println(" printing load_id value " + load_id)

        //    val a = if (i == 1) x else y
        var maxLoadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("printing maxLoadid1 step1 value " + maxLoadid1)
        maxLoadid1 = maxLoadid1 + 1
        println("printing maxLoadid1 step2 value " + maxLoadid1)

        var maxLoadid = maxLoadid1
        println("printing maxLoadid value " + maxLoadid)

        val jobname: String = "hm"
        var jobsts: String = "Success"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

        sqlcontext.sql("INSERT INTO " + auditTable + " SELECT '" + maxLoadid + "','" + jobname + "','" + Sourcetablename + "','" + db.concat(".") concat (collectionName) + "','" + load_start_dtm + "','" + load_end_dtm + "','" + hiveCount + "','" + mongoCount + "','" + hiveMongoDiff + "','" + jobsts + "'")
      }

    }

  }
  def getSparkContext(): SparkSession = {
    val hostUrl = ConfigFactory.load().getString("host_url")
    println(" printing hostUrl " + hostUrl)

    val hiveMetastore = ConfigFactory.load().getString("hive_metastore_url")
    println(" printing hiveMetastore " + hiveMetastore)
    val spark = SparkSession.builder().enableHiveSupport()
      .master("yarn")
      //  .master("local")
      .appName("MongoSparkConnector")
      .config("spark.mongodb.input.uri", hostUrl)
      .config("spark.mongodb.output.uri", hostUrl)
      .config("hive.metastore.uris", hiveMetastore)
      .getOrCreate()
    spark
  }

  object ReadHive {
    val sparkContext: SparkContext = new SparkContext()
  }

  def getHadoopConfiguration: Configuration = {
    ReadHive.sparkContext.hadoopConfiguration
  }

}  
      
==========================================================

very_old_code:

package com.org.abc

import org.apache.spark._
import org.apache.spark.sql._
import org.apache.spark.sql.Row
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.SparkSession

import com.mongodb.spark._
import com.mongodb.spark.MongoSpark
import com.mongodb.spark.config._
import com.mongodb.spark.config.ReadConfig
import com.mongodb.spark.config.WriteConfig
import com.mongodb.spark.sql._
import com.typesafe.config.ConfigFactory
import org.apache.spark.sql.functions._
import jodd.typeconverter.Convert
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import com.util.abc._
import org.apache.spark.SparkConf
//import org.apache.spark.sql.hive.HiveContext
import org.apache.hadoop.io.compress.CompressionCodec
import org.apache.hadoop.fs.{ FileSystem, FileUtil, Path }
import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.hive.HiveContext
import java.sql.Date
 

object HM extends ImportTrait {
  def main(args: Array[String]): Unit = {

    val spark: SparkSession = getSparkContext()
    val sqlcontext = spark.sqlContext
    val sparkContext = spark.sparkContext

    val currentloadTime = DateUtil.getCurrentDate("yyyyMMdd")

    val mongoSqlContext = SQLContext.getOrCreate(sparkContext)
    import mongoSqlContext.implicits._

    val hostUrl = ConfigFactory.load().getString("host_url")
    println(" printing hostUrl " + hostUrl)

    val database = ConfigFactory.load().getString("database")
    println(" printing database value " + database)

    val auditTablename = ConfigFactory.load().getString("hive.mr.db.audit.table")

    val job_configuration = ConfigFactory.load().getString("job_config")
    println(" printing job_configuration value " + job_configuration)

    val load_start_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

    val readConfig = ReadConfig(Map("uri" -> hostUrl, "database" -> database, "collection" -> job_configuration))

    // val readConfig = ReadConfig(Map("uri" -> "mongodb://srcdssrw:%40nthemDssrw@va33dlvmdb001.wellpoint.com:37043/ss?authSource=ss", "database" -> "ss", "collection" -> "spark_job_config"))

    var customRdd = MongoSpark.load(sparkContext, readConfig)
    println(" printing customRdd value " + customRdd)

    val jobName = if (args.length > 0) args(0) else "mr_details"
    println("Job Name::" + jobName)

    var filteredRdd = customRdd.filter(doc => doc.getString("job_name") == jobName)
    println("printing filteredRdd value " + filteredRdd)
    //  println(filteredRdd.count)

    println("hive_query::" + filteredRdd.first.getString("hive_query"))
    println("collection_name::" + filteredRdd.first.getString("collection_name"))

    var sourceCollection = filteredRdd.first.getString("collection_name")
    println("sourceCollection:" + sourceCollection)

    var maxDtQuery = filteredRdd.first.getString("hive_maxquery")
    println(" printing maxDtQuery value " + maxDtQuery)

    var Sourcetablename = maxDtQuery.split("""\ """).last
    //Sourcetablename = Sourcetablename.split(""".""").last
    println(" printing Sourcetablename value " + Sourcetablename)

    var maxloadDt = sqlcontext.sql(maxDtQuery)
    println(" printing maxloadDt value " + maxloadDt)

    var maxLoadIngestionDt: String = maxloadDt.first().getString(0)
    println(" printing max LoadIngestionDt value " + maxLoadIngestionDt)

    if (args.length > 1 && args(1).equals("hist")) {
      var secondArgmt: String = args(1)
      println(" printing secondArgmt value::" + secondArgmt)

      var queries = filteredRdd.first.getString("hive_query")
      println(" printing queries value " + queries)

      var partitionDF = sqlcontext.sql(queries.concat(" LIMIT 30"))
      println(" printing partitionDF value " + partitionDF.show())

      var hiveCount: Int = partitionDF.count().intValue()
      println(" printing hiveCount value " + hiveCount)

      var collectionName = filteredRdd.first.getString("collection_name")
      var db = filteredRdd.first.getString("database")

      println("mongo collection::" + collectionName)
      println("mongo database::" + db)

      if (!collectionName.isEmpty()) {
        val writeConfig = WriteConfig(Map(
          "uri" -> hostUrl,
          "database" -> db, "collection" -> collectionName))
        MongoSpark.save(partitionDF, writeConfig)
      } else {
        println("Collection is empty")
      }

      var readaudit = ReadConfig(Map("uri" -> hostUrl, "database" -> db, "collection" -> collectionName))
      var mongoDF = mongoSqlContext.loadFromMongoDB(readaudit)
      println("printing the dataframe read " + mongoDF.show(10))

      // var mongoDF = dfAudit.filter($"loadingstnid".contains(loadIngestionDt))
      // println("printing the mongo dataframe " + mongoDF)

      var mongoCount: Int = mongoDF.count().intValue()
      println("printing the mongo count " + mongoCount)

      var hiveMongoDiff: Int = hiveCount - mongoCount
      println("printing hiveMongoDiff value " + hiveMongoDiff)

      if (hiveMongoDiff > 0) {

        var inputDF = partitionDF.as("hive").join(mongoDF.as("mongofeed"), $"hive._id" === $"mongofeed._id", "inner").select("hive.*")
        var rjctrecordsDF = partitionDF.except(inputDF).repartition(10)
        println(" printing rejectedrecords " + rjctrecordsDF.show())
        rjctrecordsDF = rjctrecordsDF.drop(rjctrecordsDF.col("_id"))
        rjctrecordsDF = rjctrecordsDF.repartition(1)
        val auditTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var rejectTable = Sourcetablename.concat("_rjct")

        sqlcontext.setConf("hive.exec.dynamic.partition", "true")
        sqlcontext.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
        rjctrecordsDF.write.mode(SaveMode.Overwrite).insertInto(rejectTable)

        var maxloadID = sqlcontext.sql(" select max(btch_load_id) from " + auditTable)
        var load_id = maxloadID.first().getString(0)
        println(" printing load_id value " + load_id)

        //    val a = if (i == 1) x else y
        var maxLoadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("printing maxLoadid1 step1 value " + maxLoadid1)
        maxLoadid1 = maxLoadid1 + 1
        println("printing maxLoadid1 step2 value " + maxLoadid1)
        var maxLoadid = maxLoadid1
        println("printing maxLoadid value " + maxLoadid)

        val jobname: String = "hm"
        var jobsts: String = "Unprocessed Records"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")
        sqlcontext.sql("INSERT INTO " + auditTable + " SELECT '" + maxLoadid + "','" + jobname + "','" + Sourcetablename + "','" + db.concat(".") concat (collectionName) + "','" + load_start_dtm + "','" + load_end_dtm + "','" + hiveCount + "','" + mongoCount + "','" + hiveMongoDiff + "','" + jobsts + "'")

      }
    } else {

      val loadIngestionDt = if (args.length > 1) args(1) else maxLoadIngestionDt
      println(" printing loadIngestionDt value::" + loadIngestionDt)

      val queries = filteredRdd.first.getString("hive_query")
      println(" printing queries value " + queries)

      val partitionDF = sqlcontext.sql(queries.concat(" where load_ingstn_id=").concat("'").concat(loadIngestionDt).concat("' LIMIT 20"))
      println(" printing partitionDF value " + partitionDF.show())

      var hiveCount: Int = partitionDF.count().intValue()
      println(" printing hiveCount value " + hiveCount)

      val collectionName = filteredRdd.first.getString("collection_name")
      val db = filteredRdd.first.getString("database")
      if (!collectionName.isEmpty()) {
        val writeConfig = WriteConfig(Map(
          "uri" -> hostUrl,
          "database" -> db, "collection" -> collectionName))
        MongoSpark.save(partitionDF, writeConfig)
      } else {
        println("Collection is empty")
      }

      println("mongo collection::" + collectionName)
      println("mongo database::" + db)

      val readaudit = ReadConfig(Map("uri" -> hostUrl, "database" -> db, "collection" -> collectionName))

      var dfAudit = mongoSqlContext.loadFromMongoDB(readaudit)

      println("printing the dataframe read " + dfAudit.show(10))

      var mongoDF = dfAudit.filter($"loadingstnid".contains(loadIngestionDt))
      println("printing the mongo dataframe " + mongoDF)

      var mongoCount: Int = dfAudit.filter($"loadingstnid".contains(loadIngestionDt)).count().intValue()
      println("printing the mongo count " + mongoCount)

      var hiveMongoDiff: Int = hiveCount - mongoCount
      println("printing hiveMongoDiff value " + hiveMongoDiff)

      if (hiveMongoDiff > 0) {

        var inputDF = partitionDF.as("hive").join(mongoDF.as("mongofeed"), $"hive._id" === $"mongofeed._id", "inner").select("hive.*")
        var rjctrecordsDF = partitionDF.except(inputDF).repartition(1)

        println(" printing rejectedrecords " + rjctrecordsDF.show())

        rjctrecordsDF = rjctrecordsDF.drop(rjctrecordsDF.col("_id"))

        rjctrecordsDF = rjctrecordsDF.repartition(1)

        val auditTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var rejectTable = Sourcetablename.concat("_rjct")

        //sqlcontext.setConf("spark.sql.parquet.compression.codec", "snappy")
        sqlcontext.setConf("hive.exec.dynamic.partition", "true")
        sqlcontext.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
        rjctrecordsDF.write.mode(SaveMode.Overwrite).insertInto(rejectTable)

        var maxloadID = sqlcontext.sql(" select max(btch_load_id) from " + auditTable)
        var load_id = maxloadID.first().getString(0)
        println(" printing load_id value " + load_id)

        //    val a = if (i == 1) x else y
        var maxLoadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("printing maxLoadid1 step1 value " + maxLoadid1)

        maxLoadid1 = maxLoadid1 + 1
        println("printing maxLoadid1 step2 value " + maxLoadid1)
        var maxLoadid = maxLoadid1
        println("printing maxLoadid value " + maxLoadid)

        val jobname: String = "hm"
        var jobsts: String = "Unprocessed Records"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

        sqlcontext.sql("INSERT INTO " + auditTable + " SELECT '" + maxLoadid + "','" + jobname + "','" + Sourcetablename + "','" + db.concat(".") concat (collectionName) + "','" + load_start_dtm + "','" + load_end_dtm + "','" + hiveCount + "','" + mongoCount + "','" + hiveMongoDiff + "','" + jobsts + "'")
      } else {

        val auditTable = ConfigFactory.load().getString("hive.mr.db.audit.table")
        var loadIDDF = sqlcontext.sql("select max(btch_load_id) from " + auditTable)
        var load_id = loadIDDF.first().getString(0)
        println(" printing load_id value " + load_id)

        //    val a = if (i == 1) x else y
        var maxLoadid1: Int = if (load_id == null || load_id == "") 1 else load_id.toInt
        println("printing maxLoadid1 step1 value " + maxLoadid1)
        maxLoadid1 = maxLoadid1 + 1
        println("printing maxLoadid1 step2 value " + maxLoadid1)

        var maxLoadid = maxLoadid1
        println("printing maxLoadid value " + maxLoadid)

        val jobname: String = "hm"
        var jobsts: String = "Success"
        val load_end_dtm = DateUtil.getCurrentDate("yyyy-MM-dd HH:mm:ss")

        sqlcontext.sql("INSERT INTO " + auditTable + " SELECT '" + maxLoadid + "','" + jobname + "','" + Sourcetablename + "','" + db.concat(".") concat (collectionName) + "','" + load_start_dtm + "','" + load_end_dtm + "','" + hiveCount + "','" + mongoCount + "','" + hiveMongoDiff + "','" + jobsts + "'")
      }

    }

  }
  def getSparkContext(): SparkSession = {
    val hostUrl = ConfigFactory.load().getString("host_url")
    println(" printing hostUrl " + hostUrl)

    val hiveMetastore = ConfigFactory.load().getString("hive_metastore_url")
    println(" printing hiveMetastore " + hiveMetastore)
    val spark = SparkSession.builder().enableHiveSupport()
      .master("yarn")
      //  .master("local")
      .appName("MongoSparkConnector")
      .config("spark.mongodb.input.uri", hostUrl)
      .config("spark.mongodb.output.uri", hostUrl)
      .config("hive.metastore.uris", hiveMetastore)
      .getOrCreate()
    spark
  }

  object ReadHive {
    val sparkContext: SparkContext = new SparkContext()
  }

  def getHadoopConfiguration: Configuration = {
    ReadHive.sparkContext.hadoopConfiguration
  }

}  
      
=========================================


chinku cd

package abc.engine.get.util;

import org.apache.commons.lang3.math.NumberUtils;
import org.apache.commons.lang3.time.DurationFormatUtils;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoClientOptions.Builder;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.MongoIterable;

public class Util {
	public static boolean collectionExists(MongoDatabase db, String collectionName) {
		MongoIterable<String> collectionNames = db.listCollectionNames();
		for (final String name : collectionNames) {
			if (name.equalsIgnoreCase(collectionName)) {
				return true;
			}
		}
		return false;
	}

	public static String getHHmmss(long millisec) {
		return DurationFormatUtils.formatDuration(millisec, "H:mm:ss.SSS", true);
	}

	public static int getNum(String str, int defaultNum) {
		if (NumberUtils.isCreatable(str)) {
			return Integer.valueOf(str);
		} else {
			System.out.println(str + " is not a number format.");
			return defaultNum;
		}
	}

	public static MongoClient getMongoClient(Configs configs) {
		MongoCredential credential = MongoCredential.createCredential(configs.username, configs.database,
				configs.password.toCharArray());
		Builder options = new MongoClientOptions.Builder();
		options.connectionsPerHost(100);
		options.connectTimeout(0);
		options.maxWaitTime(0);
		options.socketTimeout(0);
		options.writeConcern(WriteConcern.ACKNOWLEDGED);
		return new MongoClient(new ServerAddress(configs.host, configs.port), credential, options.build());
	}
}
=========================
package abc.engine.get.util;

import java.text.SimpleDateFormat;
import java.util.ResourceBundle;

public class Configs {
	public static SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");
	public int numberLimit;
	public String mrDetailCollection;
	public String database;
	public String host;
	public int port;
	String username;
	String password;

	public Configs() {
		ResourceBundle prop = ResourceBundle.getBundle("engine");
		numberLimit = Util.getNum(prop.getString("numberLimit"), 0);
		mrDetailCollection = prop.getString("mrDetailCollection");
		System.out.println("writing data into collection: " + mrDetailCollection);

		database = prop.getString("mongodb.database");
		host = prop.getString("mongodb.host");
		port = Util.getNum(prop.getString("mongodb.port"), -1);
		username = prop.getString("mongodb.username");
		password = prop.getString("mongodb.password");

	}
}
=================================
package abc.engine.get.util;

import org.bson.Document;
import com.mongodb.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.Indexes;

public class Collections {
	static MongoClient mclient;
	public static MongoDatabase db;
	public static MongoCollection<Document> oneBigCollection;
	public static MongoCollection<Document> cmcmememr;
	public static MongoCollection<Document> cmcmepeprcselig;
	public static MongoCollection<Document> cmcgrgrgroup;
	public static MongoCollection<Document> cmccspicspn;
	public static MongoCollection<Document> cmcsbsbsubsc;
	public static MongoCollection<Document> cmcmemdmecrdetl;
	public static MongoCollection<Document> cmcsbadaddr;
	public static MongoCollection<Document> cmcprcpcommprac;
	public static MongoCollection<Document> cmcprprprov;
	public static MongoCollection<Document> cmcpradaddress;
	public static MongoCollection<Document> cmcmctrcdtrans;
	public static MongoCollection<Document> cmcpldspndesc;

	public Collections(Configs configs) {

		mclient = Util.getMongoClient(configs);
		db = mclient.getDatabase("PDS");
		if (!Util.collectionExists(db, configs.mrDetailCollection)) {
			db.createCollection(configs.mrDetailCollection, new CreateCollectionOptions().autoIndex(false));
		}
		oneBigCollection = db.getCollection(configs.mrDetailCollection);
		cmcmememr = db.getCollection("cmcmememr");
		cmcmepeprcselig = db.getCollection("cmcmepeprcselig");
		cmcgrgrgroup = db.getCollection("cmcgrgrgroup");
		cmccspicspn = db.getCollection("cmccspicspn");
		cmcsbsbsubsc = db.getCollection("cmcsbsbsubsc");
		cmcsbadaddr = db.getCollection("cmcsbadaddr");
		cmcprcpcommprac = db.getCollection("cmcprcpcommprac");
		cmcprprprov = db.getCollection("cmcprprprov");
		cmcpradaddress = db.getCollection("cmcpradaddress");
		cmcmctrcdtrans = db.getCollection("cmcmctrcdtrans");
		cmcmemdmecrdetl = db.getCollection("cmcmemdmecrdetl");
		cmcpldspndesc = db.getCollection("cmcpldspndesc");

		cmcmememr.createIndex(Indexes.hashed("memeck"));// int
		cmcmepeprcselig.createIndex(Indexes.hashed("memeck"));// memeck:int, cspdcat, mepeeffdt
		cmcgrgrgroup.createIndex(Indexes.hashed("grgrck"));// int

		// grgrck:int, cscsid:string, cspdcat:string, cspiid:string, cspieffdt:date
		cmccspicspn.createIndex(Indexes.compoundIndex(Indexes.hashed("grgrck")));

		cmcsbsbsubsc.createIndex(Indexes.hashed("sbsbck"));// int
		cmcsbadaddr.createIndex(Indexes.hashed("sbsbck"));// int , sbadtype
		cmcprcpcommprac.createIndex(Indexes.hashed("prcpid"));// string
		cmcprprprov.createIndex(Indexes.hashed("prprid"));// string, (non-pk)mcbrck:int
		cmcpradaddress.createIndex(Indexes.hashed("pradid"));// pradid, pradtype, pradeffdt
		cmcmctrcdtrans.createIndex(Indexes.hashed("mctrentity"));// mctrentity, mctrtype, mctrvalue
		cmcmemdmecrdetl.createIndex(Indexes.hashed("memeck"));// memeck, memdeventcd, memdhcfaeffdt
		cmcpldspndesc.createIndex(Indexes.hashed("cspiid"));// string
	}

}
============================================

package abc.engine.get.doc;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import java.util.ArrayList;
import org.bson.Document;

import com.mongodb.Block;
import com.mongodb.client.FindIterable;
import abc.engine.get.util.Collections;
import abc.engine.get.util.Configs;

public class pnInfoBuilder {
	public ArrayList<Document> getpnInfo(Document mr, Document subsc) {
		ArrayList<Document> pnInfo = new ArrayList<Document>();
		try {
			pnInfo = getPlnInf(mr, subsc);
		} catch (Exception e) {
			e.printStackTrace();
			System.out.println("mr: " + mr);
			System.out.println("subsc: " + subsc);
		}
		return pnInfo;
	}

	private ArrayList<Document> getPlnInf(Document mr, Document subsc) throws NullPointerException {
		String sbsbid = subsc.getString("sbsbid");
		// mr.memeck,grgrck --> elig
		FindIterable<Document> eligsIterable = Collections.cmcmepeprcselig
				.find(and(eq("memeck", mr.getInteger("memeck")), eq("grgrck", mr.getInteger("grgrck"))));
		ArrayList<Document> eligsList = new ArrayList<Document>();
		eligsIterable.forEach((Block<Document>) document -> {
			eligsList.add(document);
		});
		ArrayList<Document> pnInfo = new ArrayList<Document>();
		for (Document elig : eligsList) {
			Document pl = new Document();

			// CONCAT(CMC_CSPI_CS_pn.CSPI_ITS_PREFIX, CMC_SBSB_SUBSC.SBSB_ID)
			// CMC_CSPI_CS_pn PKs: CSCS_ID, CSPD_CAT, CSPI_ID, CSPI_EFF_DT, GRGR_CK
			// CMC_SBSB_SUBSC PKs: SBSB_CK
			// use an elig to find a pn.
			// elig.cscsid,cspdcat,cspiid,grgrck --> pn
			Document pn = new Document();

			Document p = (Collections.cmccspicspn
					.find(and(eq("cscsid", elig.getString("cscsid")), eq("cspdcat", elig.getString("cspdcat")),
							eq("cspiid", elig.getString("cspiid")), eq("grgrck", elig.getInteger("grgrck"))))).first();
			if (p != null) {
				System.out.println("elig: " + elig);
				pn = p;
			}
			String cspiitsprefix = pn.getString("cspiitsprefix");
			pl.put("hcid", new Document("contractId", cspiitsprefix + sbsbid));
			pl.put("subscriberId", sbsbid);
			pl.put("effectiveDt", Configs.sdf.format(elig.getDate("mepeeffdt")));
			pl.put("terminationDt", Configs.sdf.format(elig.getDate("mepetermdt")));
			pl.put("extrnlGroupId", null);

			// Using the GRGR_ID
			// when 'GAMCD000' then 'WKJA'
			// when 'KSMCD000' then 'WKGA'
			// when 'LAMCD000' then 'WKLA'
			// when 'MDMCD000' then 'WKNA'
			// when 'NVMCD000' then 'WKQA'
			// when 'NYMCD000' then 'WKKA'
			// when 'TXMCD000' then 'WKEA'
			// when 'WAMCD000' then 'WKHA'
			// when 'INMCDWP0' then 'WKXA'
			// when 'IAMCD000' then 'WKYA'
			// ***These are the GRGR_IDs created under Wave1
			// Wave 2 Additions
			// when 'WKSMMP' then 'WKSA'
			// when 'WKTMMP' then 'WKTA'
			// when 'CAMMP000' then 'WKSA'
			// when 'TXMMP000' then 'WKUA'
			// ***These GRGR_IDs will be added in the next phase with MCR
			// Wave 3 Additions (for Medicaid RX PAs)
			// DC Medicaid
			// when ‘DCMCD000' and CSCS_ID (Class) = KD01 OR CD01 , then ‘WK4A’ (DC_MEDICAID
			// – classes CD and KD)
			// when ‘DCMCD000' and CSCS_ID (Class) = IA01 OR IC01, then ‘WK5A’ (DC_ALLIANCE
			// – classes IC and FC)
			// FL Medicaid - when 'FLMCD000' then 'WKMA'
			// KY Medicaid - when 'KYMCDWP0' then 'WKVA'
			// NJ Medicaid -when 'NJMCD000' then 'WKPA'
			// VA Medicaid- when 'VAMCDWP0' then 'WQWA'
			// VA Medicaid Exclusions - Do not include the following:• VACHAMSR, VASSAMSR,
			// VACDAMSR
			// Wave 3 additions for Medicaid Medical Speciality PAs
			// TN Medicaid = TNMD
			// TX Medicaid = WKEA
			// TX Seton = TXST
			// WI MCD = WIMD
			// IA Medicaid = WKYA
			// KS Medicaid = WKGA
			// Wave 3 additions for Medicare Markets
			// Use Medicare Carrier ID = ""WM2A"" when
			// GRGRID = NYMCRWP0 and PDPD_ID =
			// (NYH03300,NYH03310,NYH0330R,NYH01200,NYH0120R,NYH01210) OR
			// GRGRID = OHMCRWP0 and PDPD_ID = OHR01300 OR
			// GRGRID = WIMCRWP0 and PDPD_ID = WIL01600
			// Use ""WM3A"" when
			// GRGRID = NYMCRWP0 and PDPD_ID =
			// (NYH03300,NYH03310,NYH0330R,NYH01200,NYH0120R,NYH01210) OR
			// GRGRID = OHMCRWP0 and PDPD_ID = OHR01300 OR
			// GRGRID = WIMCRWP0 and PDPD_ID = WIL01600
			// cmcmepeprcselig.grgrck -> cmcgrgrgroup.grgrck -> grgrid ->
			Document group = Collections.cmcgrgrgroup.find(eq("grgrck", elig.getInteger("grgrck"))).first();
			String grgrid = group.getString("grgrid");
			String carrierId = grgrid;
			switch (grgrid) {
			case "GAMCD000":
				carrierId = "WKJA";
				break;
			case "KSMCD000":
				carrierId = "WKGA";
				break;
			case "LAMCD000":
				carrierId = "WKLA";
				break;
			case "MDMCD000":
				carrierId = "WKNA";
				break;
			case "NVMCD000":
				carrierId = "WKQA";
				break;
			case "NYMCD000":
				carrierId = "WKKA";
				break;
			case "TXMCD000":
				carrierId = "WKEA";
				break;
			case "WAMCD000":
				carrierId = "WKHA";
				break;
			case "INMCDWP0":
				carrierId = "WKXA";
				break;
			case "IAMCD000":
				carrierId = "WKYA";
				break;
			case "WKSMMP":
				carrierId = "WKSA";
				break;
			case "WKTMMP":
				carrierId = "WKTA";
				break;
			case "CAMMP000":
				carrierId = "WKSA";
				break;
			case "TXMMP000":
				carrierId = "WKUA";
				break;
			}
			pl.put("carrierId", carrierId);

			// use CMC_SBSB_SUBSC.SBSB_ID
			// If groupId contains "CAMMP" then set the value to "H6229".
			// If groupId contains "TXMMP" then set the value to "H8786".
			String contractId = sbsbid;
			if (contractId.contains("CAMMP"))
				contractId = "H6229";
			else if (contractId.contains("TXMMP"))
				contractId = "H8786";
			pl.put("contractId", contractId);

			// CMC_MEMD_MECR_DETL: MEME_CK, MEMD_EVENT_CD, MEMD_HCFA_EFF_DT
			// use CMC_MEMD_MECR_DETL.MEMD_MCTR_PBP
			// use elig.MEME_CK,GRGR_CK to get cmcmemdmecrdetl
			pl.put("pbpId", "001"); // Collections.cmcmemdmecrdetl.memdmctrpbp;
			String pdpdid = pn.getString("pdpdid");
			pl.put("bpl", pdpdid);
			String pharGroupNbr = pn.getString("cspiid") + pn.getString("cscsid");
			pl.put("pharGroupNbr", pharGroupNbr); // CMC_CSPI_CS_pn.CSPI_ID + CSCS_ID
			pl.put("groupId", grgrid);

			// use elig.grgrck -> CMC_GRGR_GROUP.grgrck -> grgrname
			//
			// "For all Medicaid ("SELECT GRGR_ID FROM CMC_GRGR_GROUP where lower(GRGR_NAME)
			// like '%medicaid%';" ) pns: First 5 characters of GRGR_ID
			// For IN pn type (CICI_ID='IN'), when GRGR_ID = INMCDWP0 : (line of business
			// ID + 'GBD' ) = LOBD_ID + GBD
			// ***Medicaid pns use either the GRGR_ID or the LOBD_ID. It is known that IN
			// uses LOBD_ID and LA uses First 5 Characters of the GRGR_ID - may need
			// confirming under Wave 2
			//
			// Wave 3 additions (For RX Medicaid PA)
			// DC Medicaid = LOBD_ID + "GBD"
			// FL Medicaid = LOBD_ID
			// KY Medicaid = "KYMCD"+RIGHT(CSCS_ID,2)
			// NJ Medicaid = "NJMCD"
			// VA Medicaid = ( SEE IT ENROLLMENT FOR DETAILS)
			// VA Medicaid Exclusions/pn - Do not include the following pn types:
			// VACHAMSR, VASSAMSR, VACDAMSR
			// Crosswalk CSCS_ID with WLP/ESI Client pn Type.
			// (ESI_Client_pnType table)
			// Wave 3 additions (For MI Medicaid PA)
			// TN Medicaid = LOBD_ID + "_MI"
			// TX Medicaid = LOBD_ID
			// TX SETON = "TXSTMI"
			// WI Medicaid = "WIMDMI"
			// IA Medicaid = "IAMCD"
			// KS Medicaid = "KSMCD"
			String productType = "";
			String first5grgrid = grgrid.substring(0, Math.min(grgrid.length(), 5)); // First 5 characters of GRGR_ID
			if (group.getString("grgrname").toLowerCase().contains("medicaid")) {
				productType = first5grgrid;
			}
			if (group.getString("ciciid") == "IN" || group.getString("grgrid") == "INMCDWP0") {
				productType = "LOBD_ID" + "GBD"; // TODO: LOBD_ID
			} else if (group.getString("ciciid") == "LA" || group.getString("grgrid") == "LAMCD000") {
				productType = first5grgrid;
			}
			pl.put("productType", productType); // Mapped to same as pnType
			pl.put("claimsSrcSys", "GBDSOA");
			pnInfo.add(pl);
		}
		return pnInfo;
	}
}

=============================
package abc.engine.get.doc;

import static com.mongodb.client.model.Filters.eq;
import java.util.ArrayList;
import org.bson.Document;
import com.mongodb.Block;
import com.mongodb.client.FindIterable;
import abc.engine.get.util.Collections;

public class ptCommunicationBuilder {
	public Document getptCommunication(Document subsc) {
		Document ptCommunication = new Document();
		try {
			ptCommunication = getPtntCmmnctn(subsc);
		} catch (Exception e) {
			e.printStackTrace();
			System.out.println("subsc: " + subsc);
		}
		return ptCommunication;
	}

	private Document getPtntCmmnctn(Document subsc) throws NullPointerException {
		FindIterable<Document> addrIterable = Collections.cmcsbadaddr.find(eq("sbsbck", subsc.getInteger("sbsbck")));
		ArrayList<Document> addrList = new ArrayList<Document>();
		addrIterable.forEach((Block<Document>) document -> {
			addrList.add(document);
		});
		ArrayList<Document> address = new ArrayList<Document>();
		ArrayList<Document> phoneDetails = new ArrayList<Document>();
		for (Document addr : addrList) {
			Document ad = new Document();
			// "If mailing address populated, MDCDML NA NA This code represents mailing
			// address
			// If GBD sends home address HOME NA NA This code represents Home address
			// If GBD sends alternative HIPAA address CNFD NA NA This code represents
			// Confidential address "

			// "SELECT a.sbad_type, a.sbad_addr1, a.sbad_addr2, a.sbad_city, a.sbad_county,
			// a.sbad_state, a.sbad_zip, a.sbad_phone, a.sbad_phone_ext, a.sbad_email
			// FROM CMC_SBSB_SUBSC s
			// JOIN CMC_SBAD_ADDR a
			// ON a.SBSB_CK = s.SBSB_CK
			// AND a.SBAD_TYPE = <s.SBAD_TYPE_MAIL || s.SBAD_TYPE_HOME>
			// WHERE s.sbsb_id = ?"

			// cmcmememr.sbsbck -> cmcsbsbsubsc.sbadtypemail --cmcsbsbsubsc.sbsbck &
			// cmcsbadaddr.sbadtype=cmcsbsbsubsc.sbadtypemail--> cmcsbadaddr
			String addressTypeCd = "";
			if (addr.getString("sbadtype").equals(subsc.getString("sbadtypemail"))) {
				addressTypeCd = "MDCDML";
			} else if (addr.getString("sbadtype").equals(subsc.getString("sbadtypehome"))) {
				addressTypeCd = "HOME";
			}
			ad.put("addressTypeCd", new Document("code", addressTypeCd));

			ad.put("addressLineOne", addr.getString("sbadaddr1"));
			ad.put("addressLineTwo", addr.getString("sbadaddr2"));
			ad.put("addressLineThree", addr.getString("sbadaddr3"));
			ad.put("city", addr.getString("sbadcity"));
			ad.put("stateCd", new Document("code", addr.getString("sbadstate")));
			ad.put("zipCd", addr.getString("sbadzip"));
			address.add(ad);

			Document ph = new Document();
			String phoneTypeCd = addressTypeCd;
			ph.put("phoneTypeCd", phoneTypeCd);
			ph.put("phoneNbr", addr.getString("sbadphone"));
			phoneDetails.add(ph);
		}
		Document ptCommunication = new Document();
		ptCommunication.append("address", address).append("phoneDetails", phoneDetails);

		return ptCommunication;
	}
}
======================================
package abc.engine.get.doc;

import org.bson.Document;

import abc.engine.get.util.Configs;

public class ptInfoBuilder {
	public Document getptInfo(Document mr) {
		Document pInfo = new Document();
		try {
			pInfo = getPtntInf(mr);
		} catch (Exception e) {
			e.printStackTrace();
			System.out.println("mr: " + mr);
		}
		return pInfo;
	}

	private Document getPtntInf(Document mr) throws NullPointerException {
		Document ptInfo = new Document();
		ptInfo.put("firstNm", mr.getString("memefirstname"));
		ptInfo.put("lastNm", mr.getString("memelastname"));
		ptInfo.put("dob", Configs.sdf.format(mr.getDate("memebirthdt")));
		Document relationshipCd = new Document();
		// D - Daughter
		// H - Husband
		// M - Subscriber
		// O - Other Dependent
		// S - Son
		// W - Wife
		String relationshipCdCode = "";
		switch (mr.getString("memerel").toUpperCase()) {
		case "D":
			relationshipCdCode = "Daughter";
			break;
		case "H":
			relationshipCdCode = "Husband";
			break;
		case "M":
			relationshipCdCode = "Subscriber";
			break;
		case "O":
			relationshipCdCode = "Other Dependent";
			break;
		case "S":
			relationshipCdCode = "Son";
			break;
		case "W":
			relationshipCdCode = "Wife";
			break;
		}
		relationshipCd.put("code", mr.getString("memerel"));
		relationshipCd.put("name", relationshipCdCode);
		ptInfo.put("relationshipCd", relationshipCd);
		ptInfo.put("genderCd", new Document("code", mr.getString("memesex")));
		ptInfo.put("emplInd", null);
		return ptInfo;
	}
}

============================
package abc.engine.get.doc;

import static com.mongodb.client.model.Filters.eq;
import java.util.ArrayList;
import org.bson.Document;
import com.mongodb.client.FindIterable;
import abc.engine.get.util.Collections;

public class PcpInfoBuilder {
	public ArrayList<Document> getPcpInfo(Document subsc) {
		ArrayList<Document> pcpInfo = new ArrayList<Document>();
		try {
			pcpInfo = getPcpInf(subsc);
		} catch (Exception e) {
			e.printStackTrace();
			System.out.println("subsc: " + subsc);
		}
		return pcpInfo;
	}

	private ArrayList<Document> getPcpInf(Document subsc) throws NullPointerException {
		ArrayList<Document> pcpInfo = new ArrayList<>();
		// subsc.MCBR_CK --> CMC_PRPR_PROV[].PRCP_ID --> CMC_PRCP_COMM_PRAC
		// subsc.MCBR_CK --> CMC_PRPR_PROV[].PRCP_ID --> CMC_PRAD_ADDRESS
		int mcbrck = subsc.getInteger("mcbrck");

		// 0 situation handling. most of cases are null, same as existing API.
		if (mcbrck == 0) {
			Document pi = new Document();
			pi.put("pcpFirstNm", null);
			pi.put("pcpMiddleNm", null);
			pi.put("pcpLastNm", null);
			pi.put("pcpNpi", null);
			pi.put("pcpId", null);
			pi.put("provOrgNm", null);
			pi.put("pcpSpecialtyCd", new Document("code", null));
			pcpInfo.add(pi);
			return pcpInfo;
		}
		FindIterable<Document> provIterable = Collections.cmcprprprov.find(eq("mcbrck", mcbrck));
		for (Document prov : provIterable) {
			Document prac = Collections.cmcprcpcommprac.find(eq("prcpid", prov.getString("prcpid"))).first();

			Document pi = new Document();
			pi.put("pcpFirstNm", prac.getString("prcpfirstname")); // CMC_PRCP_COMM_PRAC.PRCP_FIRST_NAME
			pi.put("pcpMiddleNm", prac.getString("prcpmidinit")); // CMC_PRCP_COMM_PRAC.PRCP_MID_INIT
			pi.put("pcpLastNm", prac.getString("prcplastname")); // CMC_PRCP_COMM_PRAC.PRCP_LAST_NAME
			pi.put("pcpNpi", prov.getString("prprnpi")); // CMC_PRPR_PROV.PRPR_NPI
			pi.put("pcpId", prov.getString("prprid")); // CMC_PRPR_PROV.PRPR_ID

			// Provider Organization Name is being sourced from the CMC_PRPR_PROV.PRPR_NAME,
			// and is only populated when the PCP is not a physician but a facility,
			// practitioner, provider group or IPA.
			//
			// CMC_PRPR_PROV.PRPR_ENTITY:
			// F Facility
			// G Provider Group
			// I IPA
			// P Practitioner
			//
			// On practitioner provider rows, system will populate this column from entries
			// made in Common Practitioner table row's:
			// Last Name, First Name, Middle Initial, Title as follows:
			// First Name (space), Middle Initial (space), Last Name (comma or space) Title.
			pi.put("provOrgNm", prov.getString("prprname"));

			// SELECT CASE
			// WHEN P.PRPR_ENTITY IN ('G','P') THEN P.PRCF_MCTR_SPEC
			// WHEN P.PRPR_ENTITY IN ('F') THEN P.PRPR_MCTR_TYPE
			// END AS PCPSPECIALTYCD FROM CMC_PRPR_PROV P;
			String pcpSpecialtyCd = "";
			switch (prov.getString("prprentity")) {
			case "G":
				pcpSpecialtyCd = prov.getString("prcfmctrspec");
				break;
			case "P":
				pcpSpecialtyCd = prov.getString("prcfmctrspec");
				break;
			case "F":
				pcpSpecialtyCd = prov.getString("prprmctrtype");
				break;
			}
			pi.put("pcpSpecialtyCd", new Document("code", pcpSpecialtyCd));

			pcpInfo.add(pi);
		}
		return pcpInfo;
	}
}
===============================================
package abc.engine.get;

import static com.mongodb.client.model.Filters.eq;
import java.util.ArrayList;
import org.bson.Document;
import com.mongodb.client.FindIterable;
import com.mongodb.client.model.Projections;
import abc.engine.get.doc.ptCommunicationBuilder;
import abc.engine.get.doc.ptInfoBuilder;
import abc.engine.get.doc.PcpInfoBuilder;
import abc.engine.get.doc.pnInfoBuilder;
import abc.engine.get.util.Collections;
import abc.engine.get.util.Configs;
import abc.engine.get.util.Util;

public class App {
	public static void main(String[] args) throws Exception {
		Configs configs = new Configs();
		new Collections(configs);
		FindIterable<Document> mrsIterable = Collections.cmcmememr.find().projection(Projections.include(
				"memeck", "grgrck", "sbsbck", "memefirstname", "memelastname", "memebirthdt", "memerel", "memesex"));
		ArrayList<Document> mbrList = new ArrayList<Document>();
		int i = 0;
		long startGetMbr = System.currentTimeMillis();
		for (Document mbr : mrsIterable) {
			mbrList.add(mbr);
			i++;
			System.out.print((i % 100000 == 0) ? "\n" : (i % 1000 == 0) ? "." : "");
			if (configs.numberLimit > 0 && i == configs.numberLimit) {
				break;
			}
		}
		long endGetMbr = System.currentTimeMillis();
		System.out.println(String.format("Took %s to retrieved totally %d mrs.",
				Util.getHHmmss(endGetMbr - startGetMbr), mbrList.size()));

		ArrayList<Document> mrDetailList = new ArrayList<Document>();
		int insertNum = 0;
		long insertTimeMilSec = 0;
		for (Document mbr : mbrList) {
			// check each individual mr
			int sbsbck = mbr.getInteger("sbsbck");

			// always get an unique subsc from a mr.
			Document subsc = Collections.cmcsbsbsubsc.find(eq("sbsbck", sbsbck)).first();

			Document ptInfo = new ptInfoBuilder().getptInfo(mbr);

			ArrayList<Document> pnInfo = new pnInfoBuilder().getpnInfo(mbr, subsc);

			Document ptCommunication = new ptCommunicationBuilder().getptCommunication(subsc);

			ArrayList<Document> pcpInfo = new PcpInfoBuilder().getPcpInfo(subsc);

			Document mrDetail = new Document("_id", sbsbck);
			Document mrDetailValue = new Document();
			mrDetailValue.put("ptInfo", ptInfo);
			mrDetailValue.put("pnInfo", pnInfo);
			mrDetailValue.put("ptCommunication", ptCommunication);
			mrDetailValue.put("pcpInfo", pcpInfo);
			mrDetail.put("mrDetailValue", mrDetailValue);
			mrDetailList.add(mrDetail);
			if (mrDetailList.size() > 1000) {
				try {
					long strt = System.currentTimeMillis();
					Collections.oneBigCollection.insertMany(mrDetailList);
					long nd = System.currentTimeMillis();
					insertTimeMilSec += nd - strt;
					insertNum += mrDetailList.size();
				} catch (Exception me) {
					me.printStackTrace();
				}
				mrDetailList.clear();
			}
		}
		Collections.oneBigCollection.insertMany(mrDetailList);

		long end = System.currentTimeMillis();
		System.out.println(String.format("took: %s to build, %s to insert %d rows.", Util.getHHmmss(end - endGetMbr),
				Util.getHHmmss(insertTimeMilSec), insertNum));
	}
}
================================
api

package com.abc.rdpapi.controller;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import org.bson.Document;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.bind.annotation.RestController;

import com.abc.rdpapi.dto.GenderCdDTO;
import com.abc.rdpapi.dto.MemeberDetailsDTO;
import com.abc.rdpapi.dto.ptInfoDTO;
import com.abc.rdpapi.dto.pnInfoDTO;
import com.abc.rdpapi.dto.RelationshipCdDTO;
import com.abc.rdpapi.models.CmcMememrRepository;
import com.abc.rdpapi.models.Cmcmememr;
import com.abc.rdpapi.models.Cmcsbsbsubsc;
import com.abc.rdpapi.models.CmcsbsbsubscRepository;
import com.abc.rdpapi.models.Users;
import com.abc.rdpapi.models.UsersRepository;

@RestController
@RequestMapping("/rdp")
public class UserController {
	
	@Autowired
	CmcsbsbsubscRepository cmcsbsbsubscRepository;
	
	@Autowired
	UsersRepository usersRepository;

	@Autowired
	CmcMememrRepository cmcmrRepository;

	@Autowired
	MongoTemplate mongoTemplate;

	// @RequestMapping("/read")
	// public Map<String, Object> read(@RequestParam String id) {
	//
	// Users users = usersRepository.findOne(id);
	//
	// Map<String, Object> dataMap = new HashMap<String, Object>();
	// dataMap.put("message", "User found successfully");
	// dataMap.put("status", "1");
	// dataMap.put("users", users);
	// return dataMap;
	// }

//	@RequestMapping(method = RequestMethod.PUT)
//	ResponseEntity<?> add(@RequestBody String jsonString) {
//		Document doc = Document.parse(jsonString);
//		mongoTemplate.insert(doc, "foo");
//		return new ResponseEntity<>(null, HttpStatus.CREATED);
//	}
//	
//	@RequestMapping(method = RequestMethod.PUT)
//	ResponseEntity<?> add(@ResponseBody String jsonString) {
//		Document doc = Document.parse(jsonString);
//		mongoTemplate.insert(doc, "foo");
//		return new ResponseEntity<>(null, HttpStatus.CREATED);
//	}
//	
//	@RequestMapping(value='/save')
//    public ResponseEntity save(HttpServletRequest request, HttpServletResponse response){         
//		mongoTemplate.save(response);
//        return new ResponseEntity<>("Saved", HttpStatus.OK);
//    }

	@ResponseBody
	@RequestMapping(value ="/txt" )
	public String txtResponse(HttpServletResponse response){
	    String fileName = "a.txt";
	    response.setHeader("Content-Disposition", "attachment; filename=" + fileName);
	    String content = "This is txt content";
	    return content;
	}
	
	@RequestMapping(value="/getMem", method = RequestMethod.GET)
	@ResponseBody
	public MemeberDetailsDTO getMeme(@RequestParam String meme) {

		Users users = usersRepository.findByMemeck(meme);

		MemeberDetailsDTO memeberDetailsDTO = new MemeberDetailsDTO();

		ptInfoDTO ptInfo = new ptInfoDTO();

		GenderCdDTO genderCd = new GenderCdDTO();
		RelationshipCdDTO relationshipCd = new RelationshipCdDTO();

		genderCd.setCode(users.getMEME_SEX());

		relationshipCd.setCode(users.getMCRL_MEME_CREL_CD());
		relationshipCd.setName("subscriber");

		ptInfo.setGenderCd(genderCd);
		ptInfo.setRelationshipCd(relationshipCd);

		ptInfo.setDob(users.getMEME_BIRTH_DT());
		ptInfo.setFirstNm(users.getMEME_FIRST_NAME());
		ptInfo.setLastNm(users.getMEME_LAST_NAME());

		memeberDetailsDTO.setptInfo(ptInfo);
//		memeberDetailsDTO.setblock..(dto obj)

		pnInfoDTO pnInfo = new pnInfoDTO();

		pnInfo.setSubscriberId("59084238589K");

		memeberDetailsDTO.setpnInfo(pnInfo);

		return memeberDetailsDTO;
	}
	
	//sbsbck=105531000 
	@RequestMapping(value="/getSbsb", method = RequestMethod.GET)
	@ResponseBody
	public MemeberDetailsDTO getSbsb(@RequestParam String sbsbck) {

//		Cmcsbsbsubsc cmcsbsbsubsc = cmcsbsbsubscRepository.findBySbsbck(sbsbck);
//		String memeck = cmcsbsbsubsc.getSbsbck();
//		Users users = usersRepository.findByMemeck(memeck);
		Users users = usersRepository.findBySbsbck(sbsbck);

		MemeberDetailsDTO memeberDetailsDTO = new MemeberDetailsDTO();

		ptInfoDTO ptInfo = new ptInfoDTO();

		GenderCdDTO genderCd = new GenderCdDTO();
		RelationshipCdDTO relationshipCd = new RelationshipCdDTO();

		genderCd.setCode(users.getMEME_SEX());

		relationshipCd.setCode(users.getMCRL_MEME_CREL_CD());
		relationshipCd.setName("subscriber");

		ptInfo.setGenderCd(genderCd);
		ptInfo.setRelationshipCd(relationshipCd);

		ptInfo.setDob(users.getMEME_BIRTH_DT());
		ptInfo.setFirstNm(users.getMEME_FIRST_NAME());
		ptInfo.setLastNm(users.getMEME_LAST_NAME());

		memeberDetailsDTO.setptInfo(ptInfo);

		pnInfoDTO pnInfo = new pnInfoDTO();

		pnInfo.setSubscriberId("59084238589K");

		memeberDetailsDTO.setpnInfo(pnInfo);

		return memeberDetailsDTO;
	}

	@RequestMapping("/v1/getCmcMem")
	public @ResponseBody Cmcmememr getCmcMemeberById(@RequestParam Long memeck) {

		Cmcmememr cmcmr = cmcmrRepository.findByMemeck(memeck);

		return cmcmr;
	}

}

=====================
package com.abc.rdpapi.dto;

public class pnInfoDTO {

	private String subscriberId;
	private String effectiveDt;
	private String terminationDt;
	private String extrnlGroupId;
	private String carrierId;
	private String contractId;
	private String pbpId;
	private String bpl;
	private String pharGroupNbr;
	private String groupId;
	private String productType;
	private String claimsSrcSys;
	
	public String getSubscriberId() {
		return subscriberId;
	}
	public void setSubscriberId(String subscriberId) {
		this.subscriberId = subscriberId;
	}
	public String getEffectiveDt() {
		return effectiveDt;
	}
	public void setEffectiveDt(String effectiveDt) {
		this.effectiveDt = effectiveDt;
	}
	public String getTerminationDt() {
		return terminationDt;
	}
	public void setTerminationDt(String terminationDt) {
		this.terminationDt = terminationDt;
	}
	public String getExtrnlGroupId() {
		return extrnlGroupId;
	}
	public void setExtrnlGroupId(String extrnlGroupId) {
		this.extrnlGroupId = extrnlGroupId;
	}
	public String getCarrierId() {
		return carrierId;
	}
	public void setCarrierId(String carrierId) {
		this.carrierId = carrierId;
	}
	public String getContractId() {
		return contractId;
	}
	public void setContractId(String contractId) {
		this.contractId = contractId;
	}
	public String getPbpId() {
		return pbpId;
	}
	public void setPbpId(String pbpId) {
		this.pbpId = pbpId;
	}
	public String getBpl() {
		return bpl;
	}
	public void setBpl(String bpl) {
		this.bpl = bpl;
	}
	public String getPharGroupNbr() {
		return pharGroupNbr;
	}
	public void setPharGroupNbr(String pharGroupNbr) {
		this.pharGroupNbr = pharGroupNbr;
	}
	public String getGroupId() {
		return groupId;
	}
	public void setGroupId(String groupId) {
		this.groupId = groupId;
	}
	public String getProductType() {
		return productType;
	}
	public void setProductType(String productType) {
		this.productType = productType;
	}
	public String getClaimsSrcSys() {
		return claimsSrcSys;
	}
	public void setClaimsSrcSys(String claimsSrcSys) {
		this.claimsSrcSys = claimsSrcSys;
	}
	
	
	
}

==========================
package com.abc.rdpapi.models;

import java.util.Date;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

@Document
public class Cmcsbsbsubsc {
	@Id
	String _id;
	String sbsbck;
	Integer grgrck;
	String sbsbid;
	String sbsblastname;
	String sbsbfirstname;
	String sbsbmidinit;
	String sbsbtitle;
	Date sbsborigeffdt;
	String sbsbmctrsts;
	String sbsbmctrvip;
	String sbsbmctrsrsn;
	String sbsbprcssts;
	String sbsbemployid;
	Date sbsbhiredt;
	Date sbsbretiredt;
	Date sbsbconvdt;
	String sbsbfi;
	String sbsbpayclmeth;
	String sbsbeftind;
	String sbadtypehome;
	String sbadtypemail;
	String sbadtypework;
	String sbsblastnamexlow;
	Integer mcbrck;
	Date sbsbsigdt;
	Date sbsbrecddt;
	String sbsbpayfsacmeth;
	Integer sbsblocktoken;
	Date atxrsourceid;
	Date syslastupddtm;
	String sysususid;
	String sysdbuserid;
	String sbsbmlreftindnvl;
	public String get_id() {
		return _id;
	}
	public void set_id(String _id) {
		this._id = _id;
	}
	public String getSbsbck() {
		return sbsbck;
	}
	public void setSbsbck(String sbsbck) {
		this.sbsbck = sbsbck;
	}
	public Integer getGrgrck() {
		return grgrck;
	}
	public void setGrgrck(Integer grgrck) {
		this.grgrck = grgrck;
	}
	public String getSbsbid() {
		return sbsbid;
	}
	public void setSbsbid(String sbsbid) {
		this.sbsbid = sbsbid;
	}
	public String getSbsblastname() {
		return sbsblastname;
	}
	public void setSbsblastname(String sbsblastname) {
		this.sbsblastname = sbsblastname;
	}
	public String getSbsbfirstname() {
		return sbsbfirstname;
	}
	public void setSbsbfirstname(String sbsbfirstname) {
		this.sbsbfirstname = sbsbfirstname;
	}
	public String getSbsbmidinit() {
		return sbsbmidinit;
	}
	public void setSbsbmidinit(String sbsbmidinit) {
		this.sbsbmidinit = sbsbmidinit;
	}
	public String getSbsbtitle() {
		return sbsbtitle;
	}
	public void setSbsbtitle(String sbsbtitle) {
		this.sbsbtitle = sbsbtitle;
	}
	public Date getSbsborigeffdt() {
		return sbsborigeffdt;
	}
	public void setSbsborigeffdt(Date sbsborigeffdt) {
		this.sbsborigeffdt = sbsborigeffdt;
	}
	public String getSbsbmctrsts() {
		return sbsbmctrsts;
	}
	public void setSbsbmctrsts(String sbsbmctrsts) {
		this.sbsbmctrsts = sbsbmctrsts;
	}
	public String getSbsbmctrvip() {
		return sbsbmctrvip;
	}
	public void setSbsbmctrvip(String sbsbmctrvip) {
		this.sbsbmctrvip = sbsbmctrvip;
	}
	public String getSbsbmctrsrsn() {
		return sbsbmctrsrsn;
	}
	public void setSbsbmctrsrsn(String sbsbmctrsrsn) {
		this.sbsbmctrsrsn = sbsbmctrsrsn;
	}
	public String getSbsbprcssts() {
		return sbsbprcssts;
	}
	public void setSbsbprcssts(String sbsbprcssts) {
		this.sbsbprcssts = sbsbprcssts;
	}
	public String getSbsbemployid() {
		return sbsbemployid;
	}
	public void setSbsbemployid(String sbsbemployid) {
		this.sbsbemployid = sbsbemployid;
	}
	public Date getSbsbhiredt() {
		return sbsbhiredt;
	}
	public void setSbsbhiredt(Date sbsbhiredt) {
		this.sbsbhiredt = sbsbhiredt;
	}
	public Date getSbsbretiredt() {
		return sbsbretiredt;
	}
	public void setSbsbretiredt(Date sbsbretiredt) {
		this.sbsbretiredt = sbsbretiredt;
	}
	public Date getSbsbconvdt() {
		return sbsbconvdt;
	}
	public void setSbsbconvdt(Date sbsbconvdt) {
		this.sbsbconvdt = sbsbconvdt;
	}
	public String getSbsbfi() {
		return sbsbfi;
	}
	public void setSbsbfi(String sbsbfi) {
		this.sbsbfi = sbsbfi;
	}
	public String getSbsbpayclmeth() {
		return sbsbpayclmeth;
	}
	public void setSbsbpayclmeth(String sbsbpayclmeth) {
		this.sbsbpayclmeth = sbsbpayclmeth;
	}
	public String getSbsbeftind() {
		return sbsbeftind;
	}
	public void setSbsbeftind(String sbsbeftind) {
		this.sbsbeftind = sbsbeftind;
	}
	public String getSbadtypehome() {
		return sbadtypehome;
	}
	public void setSbadtypehome(String sbadtypehome) {
		this.sbadtypehome = sbadtypehome;
	}
	public String getSbadtypemail() {
		return sbadtypemail;
	}
	public void setSbadtypemail(String sbadtypemail) {
		this.sbadtypemail = sbadtypemail;
	}
	public String getSbadtypework() {
		return sbadtypework;
	}
	public void setSbadtypework(String sbadtypework) {
		this.sbadtypework = sbadtypework;
	}
	public String getSbsblastnamexlow() {
		return sbsblastnamexlow;
	}
	public void setSbsblastnamexlow(String sbsblastnamexlow) {
		this.sbsblastnamexlow = sbsblastnamexlow;
	}
	public Integer getMcbrck() {
		return mcbrck;
	}
	public void setMcbrck(Integer mcbrck) {
		this.mcbrck = mcbrck;
	}
	public Date getSbsbsigdt() {
		return sbsbsigdt;
	}
	public void setSbsbsigdt(Date sbsbsigdt) {
		this.sbsbsigdt = sbsbsigdt;
	}
	public Date getSbsbrecddt() {
		return sbsbrecddt;
	}
	public void setSbsbrecddt(Date sbsbrecddt) {
		this.sbsbrecddt = sbsbrecddt;
	}
	public String getSbsbpayfsacmeth() {
		return sbsbpayfsacmeth;
	}
	public void setSbsbpayfsacmeth(String sbsbpayfsacmeth) {
		this.sbsbpayfsacmeth = sbsbpayfsacmeth;
	}
	public Integer getSbsblocktoken() {
		return sbsblocktoken;
	}
	public void setSbsblocktoken(Integer sbsblocktoken) {
		this.sbsblocktoken = sbsblocktoken;
	}
	public Date getAtxrsourceid() {
		return atxrsourceid;
	}
	public void setAtxrsourceid(Date atxrsourceid) {
		this.atxrsourceid = atxrsourceid;
	}
	public Date getSyslastupddtm() {
		return syslastupddtm;
	}
	public void setSyslastupddtm(Date syslastupddtm) {
		this.syslastupddtm = syslastupddtm;
	}
	public String getSysususid() {
		return sysususid;
	}
	public void setSysususid(String sysususid) {
		this.sysususid = sysususid;
	}
	public String getSysdbuserid() {
		return sysdbuserid;
	}
	public void setSysdbuserid(String sysdbuserid) {
		this.sysdbuserid = sysdbuserid;
	}
	public String getSbsbmlreftindnvl() {
		return sbsbmlreftindnvl;
	}
	public void setSbsbmlreftindnvl(String sbsbmlreftindnvl) {
		this.sbsbmlreftindnvl = sbsbmlreftindnvl;
	}
}



