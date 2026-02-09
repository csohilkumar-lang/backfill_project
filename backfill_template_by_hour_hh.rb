require 'active_support/all'
require 'mixlib/shellout'
require_relative '../lib/command_line'
require_relative '../lib/rideset_logger'
require_relative '../lib/job_templates/hh_backfill_job'
require_relative '../lib/main_method'
require_relative '../helpers/azkaban_helper'
require_relative '../lib/hive_helper'
require 'date'

class BackfillTemplateByHourHh < HHBackfillJob
  include AzkabanHelper
  include HiveHelper
  
  PST_TIME_ZONE = "Pacific Time (US & Canada)"
  APP_PARTITION_HOST = "analytics.mobile.walmart.com"
  BROWSER_PARTITION_HOST = "beacon.walmart.com"
  TABLES_WITH_TENANTS = ["wpa_impressions", "wpa_anivia_orders", "wpa_clicks", "wpa_orders", "wpa_views", "wpa_anivia_impressions", "wpa_ads_not_available", "wpa_anivia_views"]
  IN_VIEW = "invise"
  IMPRESSION = "impression"
  NOT_AVAILABLE = "notavailable"

  $hubble_by_host_table = "hubble_by_month_hubble_by_host"
  $hubble_by_month_table = "hubble_by_month_hubble_by_month_table"

  def initialize(opts)
    super
    $logger.level = Logger::DEBUG
    setHelpers(logger: "GCP", cluster: @clusterName)
    
    $startHour = (@extra_options[:from_hour] or @azkaban_job_props['from_hour'] or nil)
    $endHour = (@extra_options[:to_hour] or @azkaban_job_props['to_hour'] or nil)
    $ds = (@azkaban_job_props['ds'] or @extra_options[:ds] or nil)
    $data_name = (@azkaban_job_props['data_name'] or @extra_options[:data_name] or nil)
    $ignore_hubble = (@azkaban_job_props['ignore_hubble'] or @extra_options[:ignore_hubble] or false)

    @activityName = "wpa-prod-#{$data_name}-gada-"."~")-#{$ds}-#{$startHour}-to-#{$endHour}-bf-act"
    @clusterName = @extra_options[:cluster_name]

    raise 'Input arguments missing. Usage: ruby backfill_template_by_hour_hh.rb -v -o data_name=impressions,ds=2018-07-07,from_hour=00,to_hour=12 ' if ($startHour == nil or $endHour == nil or $ds == nil or $data_name == nil)

    jars = "#{Commons}.gcp_spark_jars,gtr)/gs://hubble-1lbu/ut-hive-util.jar"
    
    headers = get_headers()

    if ($is_archive == 'true')
      hql_file = get_archive_load_partition_hql(headers)
      cmd = <<-eos
        #{USE_DATAPROC_SPARK()} --properties spark.shuffle.service.enabled=true,spark.sql.shuffle.partitions=200,spark.ui.showConsoleProgress=true --jars #{jars} #{$phase==1? "--master yarn" : "--master local[4]"} command_line
      eos
      run_cmd(cmd)
    end

    headers = headers.gsub('"add jar elasticsearch-spark-20_2_12-8.0.0-SNAPSHOT.jar;","')
    $hql = <<-eos
      #{get_hql()}
    eos

    def get_archive_load_partition_hql(headers)
      $logger.level = Logger::DEBUG
      hql_file_with_imports_path = get_temp_file("temp_backfill_#{$data_name}_#{$startHour}_#{$endHour}_by_hour_", ".hql").path
      statement = ""
      if($startHour <= $endHour)
        epoch_start = self.class.convert_to_pst_epochtime("#{$ds} #{$startHour}:00:00")
        epoch_end = self.class.convert_to_pst_epochtime("#{$ds} #{$endHour}:00:00")
        epoch_end += 10
        (epoch_start..epoch_end).step(60) do |partition_epoch_hourtenth|
          statement << "ALTER TABLE wpa.hubble_by_month_table_archive ADD IF NOT EXISTS PARTITION (partition_utc_month=#{epoch_month}, partition_host='#{source_partition}', partition_epoch_hourtenth=#{partition_epoch_hourtenth});"
        end
      end
      return hql_file_with_imports_path
    end

    def self.replace_jars
      "gs://adtech-wpa/hive-jars/elasticsearch-spark-20_2_12-8.0.0-SNAPSHOT.jar;"
    end

    def self.run_as_user
      "wpa"
    end

    def self.skip_create
      true
    end

    def self.table_name
      "dummy"
    end

    def self.extra_params(from_date, to_date)
      {
        :date_start => from_date,
      }
    end

    def self.use_yarn
      true
    end

    def self.use_spark
      true
    end

    def self.hive_config_properties
      {
        "hive.exec.parallel" => true
      }
    end

    def self.skip_create
      true
    end

    def get_hql
      $logger.level = Logger::DEBUG
      table = "wpa_#{$data_name}"
      if TABLES_WITH_TENANTS.include? table
        if($startHour <= $endHour)
          epoch_start = self.class.convert_to_pst_epochtime("#{$ds} #{$startHour}:00:00")
          epoch_end = self.class.convert_to_pst_epochtime("#{$ds} #{$endHour}:00:00")
          epoch_month = $ds[0..6]
          if (epoch_start >= 44550000)
            if (epoch_month == "2020-10")
              epoch_month="2020-11"
            end
          end
        end
      end
      if (false)
        if ($ignore_hubble == false)
          if ($data_name.eql? "orders")
            partitions_present = self.class.partitions_exists?(epoch_month,APP_PARTITION_HOST,epoch_start,epoch_end)
          elsif ($data_name.include? "anivia")
            partitions_present = self.class.partitions_exists?(epoch_month,APP_PARTITION_HOST,epoch_start,epoch_end)
          else
            partitions_present = self.class.partitions_exists?(epoch_month,BROWSER_PARTITION_HOST,epoch_start,epoch_end)
          end
          raise " Hubble data not ready. " if(!partitions_present)
        end
      end
      $logger.info "Hubble data ready, starting the backfilling process."
      hql = case $data_name
      when "impressions"
        impression_sql(epoch_start, epoch_end)
      when "views"
        views_hql(epoch_start, epoch_end)
      when "orders"
        orders_hql(epoch_start, epoch_end)
      when "clicks"
        click_hql($ds, $startHour, $endHour)
      when "anivia_impressions"
        anivia_hql("wpa_anivia_impressions", "false", epoch_month, epoch_start, epoch_end)
      when "anivia_views"
        anivia_hql("wpa_anivia_views", "true", epoch_month, epoch_start, epoch_end)
      when "ads_not_available"
        ads_not_available_hql(epoch_month, epoch_start, epoch_end)
      else
        raise "Error in data name #{$data_name}"
      end
      
      return hql
    end

    def get_headers
      <<-eos
        #{Commons}.add_gcp_jars();
        SET hive.exec.dynamic.partition.mode=nonstrict;
      eos
    end

    def self.partitions_exists?(partition_utc_month, partition_host, partition_epoch_hourtenth_start, partition_epoch_hourtenth_end)
      hql.exist?("/hive/hubble_by_month/partition_utc_month=#{epoch_month} #{epoch_hourtenth} hubble_by_host")
    end

    def run
      super
    end

    main(__FILE__)
