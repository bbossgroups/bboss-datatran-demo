package org.frameworkset.datatran.imp.jobflow.file2clickhouse;
/**
 * Copyright 2020 bboss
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

import com.frameworkset.common.poolman.Record;
import com.frameworkset.common.poolman.SQLExecutor;
import com.frameworkset.common.poolman.handle.NullRowHandler;
import org.frameworkset.tran.CommonRecord;
import org.frameworkset.tran.DataRefactor;
import org.frameworkset.tran.ImportEndAction;
import org.frameworkset.tran.config.ImportBuilder;
import org.frameworkset.tran.context.Context;
import org.frameworkset.tran.context.ImportContext;
import org.frameworkset.tran.ftp.FtpConfig;
import org.frameworkset.tran.input.excel.ExcelFileConfig;
import org.frameworkset.tran.input.file.FileConfig;
import org.frameworkset.tran.input.file.FileFilter;
import org.frameworkset.tran.input.file.FilterFileInfo;
import org.frameworkset.tran.jobflow.context.JobFlowNodeExecuteContext;
import org.frameworkset.tran.plugin.db.output.DBOutputConfig;
import org.frameworkset.tran.plugin.file.input.FileInputConfig;
import org.frameworkset.util.concurrent.Count;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

/**
 * <p>Description: 工作流第一个数据采集节点构建器：从FTP服务器采集txt格式的明细数据文件，
 * 逐行读取后与参考表（temptable）做关联补全，再批量写入目标数据库（sql-dbtran.xml中的insertcityperson）。</p>
 * <p>节点执行结束后会把本节点处理的记录数写入流程上下文（key：handleFiles），
 * 供后续数据采集节点的触发器判断是否需要触发执行。</p>
 * <p>Copyright (c) 2020</p>
 * @Date 2021/2/1 14:39
 * @author biaoping.yin
 * @version 1.0
 */
public class FtpExcelFile2DBDemo {
	private static Logger logger = LoggerFactory.getLogger(FtpExcelFile2DBDemo.class);

	/**
	 * 构建数据采集作业（ImportBuilder）
	 * @param jobFlowNodeExecuteContext 当前工作流节点的执行上下文，用于回写流程上下文数据
	 * @return 数据采集作业构建器
	 */
	public   ImportBuilder buildImportBuilder	(JobFlowNodeExecuteContext jobFlowNodeExecuteContext ){

/**
 * 案例对应的表结构
 * CREATE TABLE
 *     filelog
 *     (
 *         id VARCHAR(100),
 *         MESSAGE text,
 *         title VARCHAR(1024),
 *         collecttime DATETIME,
 *         author VARCHAR(100),
 *         subtitle VARCHAR(450),
 *         optime DATETIME,
 *         path VARCHAR(200),
 *         hostname VARCHAR(100),
 *         pointer bigint(10),
 *         hostip VARCHAR(100),
 *         fileId VARCHAR(200),
 *         tag VARCHAR(45),
 *         PRIMARY KEY (id),
 *     )
 *     ENGINE=InnoDB DEFAULT CHARSET=utf8;
 */
		ImportBuilder importBuilder = new ImportBuilder();
		importBuilder.setBatchSize(500)//设置批量入库的记录数
				.setFetchSize(1000);//设置按批读取文件行数
		//设置强制刷新检测空闲时间间隔，单位：毫秒，在空闲flushInterval后，还没有数据到来，强制将已经入列的数据进行存储操作，默认8秒,为0时关闭本机制
		importBuilder.setFlushInterval(10000l);

		//文件输入插件配置
		FileInputConfig config = new FileInputConfig();
		//FTP服务器配置：从/home/ecs/failLog目录下载文件
		FtpConfig ftpConfig = new FtpConfig().setFtpIP("127.0.0.1").setFtpPort(5322)
				.setFtpUser("ecs").setFtpPassword("ecs@123")
				.setRemoteFileDir("/home/ecs/failLog");
		
		//shebao_org,person_no, name, cert_type,cert_no,zhs_item  ,zhs_class ,zhs_sub_class,zhs_year  , zhs_level
		//配置excel文件列与导出字段名称映射关系
		FileConfig excelFileConfig = new ExcelFileConfig().setFtpConfig(ftpConfig)
				.setSourcePath("D:\\excelfiles/ftp")//指定目录
				.setFileFilter(new FileFilter() {
					@Override
					public boolean accept(FilterFileInfo fileInfo, FileConfig fileConfig) {
						//判断是否采集文件数据，返回true标识采集，false 不采集
						String fileName = fileInfo.getFileName();
						
						boolean needDown = fileInfo.getFileName().endsWith(".txt");
						return needDown;
					}
				})//指定文件过滤器
				.setSkipHeaderLines(1)//忽略第一行
				.setCloseEOF(true);
		
		ftpConfig.setDownloadWorkThreads(3);		//FTP文件下载线程数
		config.setMaxFilesThreshold(2);				//每批最多处理的文件数
		excelFileConfig.addCellMapping(0,"shebao_org")
				.addCellMapping(1,"person_no")
				.addCellMapping(2,"name")
				.addCellMapping(3,"cert_type")

				.addCellMapping(4,"cert_no","")
				.addCellMapping(5,"zhs_item")

				.addCellMapping(6,"zhs_class")
				.addCellMapping(7,"zhs_sub_class")
				.addCellMapping(8,"zhs_year","2022")
				.addCellMapping(9,"zhs_level","1");
		config.addConfig(excelFileConfig);


		config.setEnableMeta(true);
		importBuilder.setInputConfig(config);
		//指定输出数据源名称，在application.properties文件中配置

//导出到数据源配置
		
		//增量配置开始
		importBuilder.setFromFirst(true);//setFromfirst(false)，如果作业停了，作业重启后从上次截止位置开始采集数据，
		//setFromfirst(true) 如果作业停了，作业重启后，重新开始采集数据
		importBuilder.setLastValueStorePath("ftpexcelfilelogdb_import");//记录上次采集的增量字段值的文件路径，作为下次增量（或者重启后）采集数据的起点，不同的任务这个路径要不一样
		//增量配置结束


		final Count count = new Count();
		/**
		 * 数据加工处理：逐条加工采集到的记录
		 * 1、添加行号rowNo（通过addIgnoreFieldMapping排除，不参与入库字段映射）
		 * 2、根据userId从参考表temptable查询补充字段，查不到则丢弃该记录
		 */
		importBuilder.setDataRefactor(new DataRefactor() {
			public void refactor(Context context) throws Exception  {

				//shebao_org,person_no, name, cert_type,cert_no,zhs_item  ,zhs_class ,zhs_sub_class,zhs_year  , zhs_level

				context.addFieldValue("rowNo",count.getCount());
				context.addIgnoreFieldMapping("rowNo");
				String userId = context.getStringValue("userId");
				//根据userId从参考表temptable查询需要补充的字段
				Map result = SQLExecutor.queryObject(Map.class,"select * from temptable where userId=?",userId);
				if(result != null){
					//将参考表查询到的字段合并到当前记录
					context.addFieldValues(result,true);
				}
				else{
					//参考表无对应数据，丢弃当前记录
					context.setDrop(true);
					return;
				}
				 
				count.increament();

//				logger.info(SimpleStringUtil.object2json(values));
			}

			/**
			 * 将参考表记录（origine）合并到匹配的采集记录中
			 * @param origine 参考表temptable查询到的记录
			 * @param records 本批次采集到的记录集合
			 */
			private void mergeData(Record origine,List<CommonRecord> records ) throws Exception {
				String userId = origine.getString("userId");
				for(CommonRecord commonRecord:records){
					if(userId != null && userId.equals(commonRecord.getStringValue("userId"))){
						//将参考记录的所有字段合并到采集记录中，便于后续入库到宽表
						commonRecord.getDatas().putAll((Map)origine);
					}
				}
			}

			/**
			 * 批次加工完成回调：根据本批次记录的userId批量查询参考表数据，并合并到对应记录中
			 * @param records 本批次采集到的记录集合
			 */
			public void endRefactor(List<CommonRecord> records) throws Exception {
				if(records == null || records.isEmpty()){
					return;
				}
				//根据本批次记录构建userId的in查询条件
				StringBuilder userIds = new StringBuilder();
				for(CommonRecord commonRecord:records){
					String userId = commonRecord.getStringValue("userId");
					if(userId == null){
						continue;
					}
					if(userIds.length() > 0){
						userIds.append(",");
					}
					userIds.append("'").append(userId).append("'");
				}
				if(userIds.length() == 0){
					return;
				}
				SQLExecutor.queryWithDBNameByNullRowHandler(new NullRowHandler() {
					@Override
					public void handleRow(Record origine) throws Exception {
						
						mergeData(origine,records);
						
						
					}
				},"test", "select * from temptable where userId in ("+userIds+")");
				
			}
		});
		
		 
		DBOutputConfig dbOutputConfig = new DBOutputConfig();
		dbOutputConfig
				.setSqlFilepath("sql-dbtran.xml")
				
				.setDbName("test")//指定目标数据库，在application.properties文件中配置
//				.setDbDriver("com.mysql.cj.jdbc.Driver") //数据库驱动程序，必须导入相关数据库的驱动jar包
//				.setDbUrl("jdbc:mysql://localhost:3306/bboss?useUnicode=true&allowPublicKeyRetrieval=true&characterEncoding=utf-8&useSSL=false&rewriteBatchedStatements=true")
//				.setDbUser("root")
//				.setDbPassword("123456")
//				.setValidateSQL("select 1")
//				.setUsePool(true)//是否使用连接池
				.setInsertSqlName("insertcityperson")//指定新增的sql语句名称，在配置文件中配置：sql-dbtran.xml
				
				/**
				 * 是否在批处理时，将insert、update、delete记录分组排序
				 * true：分组排序，先执行insert、在执行update、最后执行delete操作
				 * false：按照原始顺序执行db操作，默认值false
				 * @param optimize
				 * @return
				 */
				.setOptimize(false);//指定查询源库的sql语句，在配置文件中配置：sql-dbtran.xml
		importBuilder.setOutputConfig(dbOutputConfig);
		//映射和转换配置结束

		/**
		 * 内置线程池配置，实现多线程并行数据导入功能，作业完成退出时自动关闭该线程池
		 */
		importBuilder.setParallel(true);//设置为多线程并行批量导入,false串行
		importBuilder.setQueue(10);//设置批量导入线程池等待队列长度
		importBuilder.setThreadCount(6);//设置批量导入线程池工作线程数量
		importBuilder.setContinueOnError(true);//任务出现异常，是否继续执行作业：true（默认值）继续执行 false 中断作业执行
		importBuilder.setPrintTaskLog(true);

		/**
		 * 作业执行结束回调：将本节点处理的记录数写入工作流上下文，
		 * 供下一个数据采集节点通过触发器（上下文key：handleFiles）判断是否需要触发执行
		 */
		importBuilder.setImportEndAction(new ImportEndAction() {
			@Override
			public void endAction(ImportContext importContext, Exception e) {
				jobFlowNodeExecuteContext.addJobFlowContextData("handleFiles", count.getCount());
			}
		});

		/**
		 * 返回数据采集作业构建器
		 */
		return importBuilder;
	}
}
