package org.frameworkset.datatran.imp.file;
/**
 * Copyright 2008 biaoping.yin
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import org.frameworkset.elasticsearch.ElasticSearchHelper;
import org.frameworkset.elasticsearch.boot.ElasticSearchBoot;
import org.frameworkset.elasticsearch.entity.KeyMap;
import org.frameworkset.tran.*;
import org.frameworkset.tran.Record;
import org.frameworkset.tran.config.ImportBuilder;
import org.frameworkset.tran.context.Context;
import org.frameworkset.tran.context.ImportContext;
import org.frameworkset.tran.input.file.FileConfig;
import org.frameworkset.tran.input.file.FileFilter;
import org.frameworkset.tran.input.file.FilterFileInfo;
import org.frameworkset.tran.metrics.TaskMetrics;
import org.frameworkset.tran.plugin.es.output.ElasticsearchOutputConfig;
import org.frameworkset.tran.plugin.file.input.FileInputConfig;
import org.frameworkset.tran.record.SplitHandler;
import org.frameworkset.tran.schedule.TaskContext;
import org.frameworkset.tran.task.TaskCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * <p>Description: 同步处理程序，如需调试同步功能，直接运行main方法即可
 * <p></p>
 * <p>Copyright (c) 2018</p>
 * @Date 2018/9/27 20:38
 * @author biaoping.yin
 * @version 1.0
 */
public class FileInputWithSplitRecordMultiField {
	private static Logger logger = LoggerFactory.getLogger(FileInputWithSplitRecordMultiField.class);
	public static void main(String args[]){
		FileInputWithSplitRecordMultiField dbdemo = new FileInputWithSplitRecordMultiField();
		boolean dropIndice = true;//CommonLauncher.getBooleanAttribute("dropIndice",false);//同时指定了默认值
		dbdemo.scheduleTimestampImportData(dropIndice);
	}

	/**
	 * elasticsearch地址和数据库地址都从外部配置文件application.properties中获取，加载数据源配置和es配置
	 */
	public void scheduleTimestampImportData(boolean dropIndice){
		ImportBuilder importBuilder = ImportBuilder.newInstance();
		importBuilder.setImportStartAction(new ImportStartAction() {
			@Override
			public void startAction(ImportContext importContext) {
				Map properties = new HashMap();
				
				properties.put("elasticsearch.serverNames","test");
				properties.put("test.elasticsearch.rest.hostNames","192.168.137.1:9200");
				properties.put("test.elasticsearch.showTemplate","false");
				properties.put("test.elasticUser","elastic");
				properties.put("test.elasticPassword","changeme");
				properties.put("test.elasticsearch.failAllContinue","true");
				properties.put("test.http.timeoutSocket","60000");
				properties.put("test.http.timeoutConnection","40000");
				properties.put("test.http.connectionRequestTimeout","70000");
				properties.put("test.http.maxTotal","200");
				properties.put("test.http.defaultMaxPerRoute","100");//查询索引表demo中的文档数据
				ElasticSearchBoot.boot(properties);
				//增量定时任务不要删表，但是可以通过删表来做初始化操作
				if(dropIndice) {
					try {
						//清除测试表,导入的时候回重建表，测试的时候加上为了看测试效果，实际线上环境不要删表
						String repsonse = ElasticSearchHelper.getRestClientUtil("test").dropIndice("employee");
						System.out.println(repsonse);
					} catch (Exception e) {
					}
				}
			}
			
			@Override
			public void afterStartAction(ImportContext importContext) {
				
			}
		});
		
		
		FileInputConfig fileInputConfig = new FileInputConfig();
		//.*.txt.[0-9]+$
		//[17:21:32:388]
//    config.addConfig(new FileConfig("D:\\ecslog",//指定目录
//          "error-2021-03-27-1.log",//指定文件名称，可以是正则表达式
//          "^\\[[0-9]{2}:[0-9]{2}:[0-9]{2}:[0-9]{3}\\]")//指定多行记录的开头识别标记，正则表达式
//          .setCloseEOF(false)//已经结束的文件内容采集完毕后关闭文件对应的采集通道，后续不再监听对应文件的内容变化
////            .setMaxBytes(1048576)//控制每条日志的最大长度，超过长度将被截取掉
//          //.setStartPointer(1000l)//设置采集的起始位置，日志内容偏移量
//          .addField("tag","error") //添加字段tag到记录中
//          .setExcludeLines(new String[]{"\\[DEBUG\\]"}));//不采集debug日志
		
		fileInputConfig.addConfig(new FileConfig()
						.setSourcePath("C:\\workspace\\bbossgroups\\bboss-demos\\etl-elasticsearch\\bboss-datatran-demo\\data")//指定目录
						 .setFileFilter(new FileFilter() {
							@Override
							public boolean accept(FilterFileInfo fileInfo, FileConfig fileConfig) {
								//判断是否采集文件数据，返回true标识采集，false 不采集
								return fileInfo.getFileName().endsWith(".txt");
							}
						}).setCloseEOF(true)
						//指定文件过滤器
						.addField("tag","elasticsearch")//添加字段tag到记录中
				//          .setIncludeLines(new String[]{".*ERROR.*"})//采集包含ERROR的日志
				//.setExcludeLines(new String[]{".*endpoint.*"}))//采集不包含endpoint的日志
		);
		fileInputConfig.setJsondata( true);
		fileInputConfig.setDisableScanNewFiles(true);
		fileInputConfig.setDisableScanNewFilesCheckpoint(true);//启用增量状态Checkpoint机制
//启用元数据，将元数据信息附带到记录中
		fileInputConfig.setEnableMeta(false);
		importBuilder.setInputConfig(fileInputConfig);

 
		importBuilder.setSplitHandler(new SplitHandler() {
			@Override
			public List<KeyMap> splitRecord(TaskContext taskContext,
														   Record record) {
				List<String> ids = (List<String>)record.getValue("ids");
				
				List<String> names = (List<String>)record.getValue("names");
				List<KeyMap> splitDatas = new ArrayList<>(ids.size());
				//模拟将数据切割为10条记录
				for(int i = 0 ; i < ids.size(); i ++){
					KeyMap d = new KeyMap();
					d.put("id",ids.get(i));
					
					d.put("name",names.get(i));
//					d.setKey(SimpleStringUtil.getUUID());//如果是往kafka推送数据，可以设置推送的key
					splitDatas.add(d);
				}
				return splitDatas;
			}
		});
		//最终输出到Elasticsearch时，去掉ids和names字段
		importBuilder.addIgnoreFieldMapping("ids");
		importBuilder.addIgnoreFieldMapping("names");
		/**
		 * es相关配置
		 */
		ElasticsearchOutputConfig elasticsearchOutputConfig = new ElasticsearchOutputConfig();
		elasticsearchOutputConfig.setTargetElasticsearch("test");
		elasticsearchOutputConfig
				.setIndex("employee"); //必填项
//				.setIndexType("dbdemosplit") //es 7以后的版本不需要设置indexType，es7以前的版本必需设置indexType
//				.setRefreshOption("refresh")//可选项，null表示不实时刷新，importBuilder.setRefreshOption("refresh");表示实时刷新
		//elasticsearchOutputConfig.setEsIdField("log_id");//设置文档主键，不设置，则自动产生文档id

		elasticsearchOutputConfig.setDebugResponse(true);//设置是否将每次处理的reponse打印到日志文件中，默认false
		elasticsearchOutputConfig.setDiscardBulkResponse(false);//设置是否需要批量处理的响应报文，不需要设置为false，true为需要，默认false
		/**
		 elasticsearchOutputConfig.setEsIdGenerator(new EsIdGenerator() {
		 //如果指定EsIdGenerator，则根据下面的方法生成文档id，
		 // 否则根据setEsIdField方法设置的字段值作为文档id，
		 // 如果默认没有配置EsIdField和如果指定EsIdGenerator，则由es自动生成文档id

		 @Override
		 public Object genId(Context context) throws Exception {
		 return SimpleStringUtil.getUUID();//返回null，则由es自动生成文档id
		 }
		 });
		 */
		importBuilder.setOutputConfig(elasticsearchOutputConfig);

		importBuilder.setUseJavaName(true) //可选项,将数据库字段名称转换为java驼峰规范的名称，true转换，false不转换，默认false，例如:doc_id -> docId
				.setPrintTaskLog(true) //可选项，true 打印任务执行日志（耗时，处理记录数） false 不打印，默认值false
				.setBatchSize(1000);  //可选项,批量导入es的记录数，默认为-1，逐条处理，> 0时批量处理

	    
		/**
		 * 重新设置es数据结构
		 */
		importBuilder.setDataRefactor(new DataRefactor() {
			public void refactor(Context context) throws Exception  {
				context.addFieldValue("collecttime",new Date());
			}
		});
		//映射和转换配置结束

		/**
		 * 内置线程池配置，实现多线程并行数据导入功能，作业完成退出时自动关闭该线程池
		 */
		importBuilder.setParallel(true);//设置为多线程并行批量导入,false串行
		importBuilder.setQueue(10);//设置批量导入线程池等待队列长度
		importBuilder.setThreadCount(10);//设置批量导入线程池工作线程数量
		importBuilder.setContinueOnError(true);//任务出现异常，是否继续执行作业：true（默认值）继续执行 false 中断作业执行

		importBuilder.setExportResultHandler(new ExportResultHandler<String>() {
			@Override
			public void success(TaskCommand<String> taskCommand, String result) {
				TaskMetrics taskMetrics = taskCommand.getTaskMetrics();
				logger.info(taskMetrics.toString());
				logger.debug(result);
			}

			@Override
			public void error(TaskCommand<String> taskCommand, String result) {
				TaskMetrics taskMetrics = taskCommand.getTaskMetrics();
				logger.info(taskMetrics.toString());
				logger.debug(result);
			}

			@Override
			public void exception(TaskCommand<String> taskCommand, Throwable exception) {
				TaskMetrics taskMetrics = taskCommand.getTaskMetrics();
				logger.debug(taskMetrics.toString());
			}


		});
		/**
		 * 执行文件数据导入es操作
		 */
		DataStream dataStream = importBuilder.builder();
		dataStream.execute();//执行导入操作


	}

}
