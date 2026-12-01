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

import com.frameworkset.common.poolman.ConfigSQLExecutor;
import com.frameworkset.common.poolman.Record;
import com.frameworkset.common.poolman.SQLExecutor;
import com.frameworkset.common.poolman.handle.NullRowHandler;
import org.frameworkset.spi.assemble.PropertiesContainer;
import org.frameworkset.spi.assemble.PropertiesUtil;
import org.frameworkset.tran.CommonRecord;
import org.frameworkset.tran.DataRefactor;
import org.frameworkset.tran.config.ImportBuilder;
import org.frameworkset.tran.context.Context;
import org.frameworkset.tran.ftp.FtpConfig;
import org.frameworkset.tran.input.excel.ExcelFileConfig;
import org.frameworkset.tran.input.file.FileConfig;
import org.frameworkset.tran.input.file.FileFilter;
import org.frameworkset.tran.input.file.FilterFileInfo;
import org.frameworkset.tran.jobflow.context.JobFlowNodeExecuteContext;
import org.frameworkset.tran.plugin.custom.output.CustomOutPutContext;
import org.frameworkset.tran.plugin.custom.output.CustomOutPutV1;
import org.frameworkset.tran.plugin.custom.output.CustomOutputConfig;
import org.frameworkset.tran.plugin.file.input.FileInputConfig;
import org.frameworkset.util.concurrent.Count;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 参考文档：https://esdoc.bbossgroups.com/#/datatran-plugins?id=_14-%E6%96%87%E4%BB%B6%E9%87%87%E9%9B%86%E6%8F%92%E4%BB%B6
 * <p>Description: 从FTP服务器采集txt格式的明细数据文件，逐行读取后与参考表（temptable）做关联补全，
 * 再通过自定义输出插件（CustomOutPutV1）批量写入宽表，演示文件采集+自定义输出的处理模式。</p>
 * <p>Copyright (c) 2020</p>
 * @Date 2021/2/1 14:39
 * @author biaoping.yin
 * @version 1.0
 */
public class FtpExcelFile2CustomoutputDemo {
	private static Logger logger = LoggerFactory.getLogger(FtpExcelFile2CustomoutputDemo.class);

	/**
	 * 构建数据采集作业（ImportBuilder）
	 * @param jobFlowNodeExecuteContext 当前工作流节点的执行上下文
	 * @return 数据采集作业构建器
	 */
	public   ImportBuilder buildImportBuilder	(JobFlowNodeExecuteContext jobFlowNodeExecuteContext ){
		PropertiesContainer propertiesContainer = PropertiesUtil.getPropertiesContainer();
		//从系统属性或环境变量中获取批量导入线程数，默认10
		int workThreads = propertiesContainer.getIntSystemEnvProperty("workThreads",10);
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
		importBuilder.setBatchSize(5000)//设置批量入库的记录数
				.setFetchSize(1000);//设置按批读取文件行数
		//设置强制刷新检测空闲时间间隔，单位：毫秒，在空闲flushInterval后，还没有数据到来，强制将已经入列的数据进行存储操作，默认8秒,为0时关闭本机制
		importBuilder.setFlushInterval(10000l);

		//文件输入插件配置
		FileInputConfig config = new FileInputConfig();
		//FTP服务器配置：从/home/ecs/failLog目录下载文件
		FtpConfig ftpConfig = new FtpConfig().setFtpIP("127.0.0.1").setFtpPort(5322)
				.setFtpUser("ecs").setFtpPassword("ecs@123")
				.setRemoteFileDir("/home/ecs/failLog");
		//FTP协议有效（sftp无效），Sets the character encoding to be used by the FTP control connection. Some FTP servers require that commands be issued in a non-ASCII encoding like
		//UTF-8 so that file names with multi-byte character representations (e.g, Big 8) can be specified.
		ftpConfig.setEncoding("UTF-8");	
		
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

//导出到数据源配置
		
		//增量配置开始
		//setFromfirst(true) 如果作业停了，作业重启后，重新开始采集数据
		config.setDisableScanNewFiles(true); //设置一次性扫描采集，每次调度一次，执行一次扫描需采集文件，本批次扫描到的所有文件采集完毕后不再扫描新文件，作业自动关闭，依赖外部调度引擎（比如工作流调度）执行下一次调度来完成后续新增文件采集
		config.setDisableScanNewFilesCheckpoint(false);//记录文件采集状态，避免重复采集文件,一次性扫描采集时设置有效
		importBuilder.setStatusDbname("test");//增量状态数据源
		importBuilder.setLastValueStoreTableName("bihe_tagfile_increament_table");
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
				//如需查询配置在ConfigSQLExecutor对应的xml文件中的sql，可按如下方式使用（需先按规范配置好xml文件及sql语句名称）
				//ConfigSQLExecutor configSQLExecutor = new ConfigSQLExecutor("xxxx.xml");
				//configSQLExecutor.queryObject(Map.class,"sqlxxxxx",userId);
				//configSQLExecutor.queryObjectWithDBName(Map.class,"test1","sqlxxxxx",userId);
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
			 
		});
		
		 
		CustomOutputConfig customOutputConfig = new CustomOutputConfig();
		customOutputConfig.setCustomOutPutV1(new CustomOutPutV1() {
			@Override
			public void handleData(CustomOutPutContext customOutPutContext)   {
				//获取本批次加工完成的记录
				List<CommonRecord> datas = customOutPutContext.getDatas();
				List<Map> datats = new ArrayList<>();
				for(CommonRecord record:datas){
					datats.add(record.getDatas());
				}
				//根据本批次记录的userId构建in查询条件
				StringBuilder userIds = new StringBuilder();
				for(Map data:datats){
					Object userId = data.get("userId");
					if(userId == null){
						continue;
					}
					if(userIds.length() > 0){
						userIds.append(",");
					}
					userIds.append("'").append(userId).append("'");
				}
				//根据userId批量查询参考表数据并合并到本批次记录中
				if(userIds.length() > 0){
					try {
						SQLExecutor.queryWithDBNameByNullRowHandler(new NullRowHandler() {
							@Override
							public void handleRow(Record origine) throws Exception {
								
								mergeData(origine,datats);
								
								
							}
						},"test", "select * from temptable where userId in ("+userIds+")");
					} catch (SQLException e) {
						throw new RuntimeException(e);
					}
				}
				try {
					//将补充完整的记录批量写入宽表（insert语句中的字段需与实际宽表保持一致）
					SQLExecutor.insertBeans("target",
							"insert into cityperson_wide(shebao_org,person_no,name,cert_type,cert_no,zhs_item,zhs_class,zhs_sub_class,zhs_year,zhs_level) " +
							"values(#[shebao_org],#[person_no],#[name],#[cert_type],#[cert_no],#[zhs_item],#[zhs_class],#[zhs_sub_class],#[zhs_year],#[zhs_level])",
							datats);
					
				} catch (SQLException e) {
					throw new RuntimeException(e);
				}
			}
		});
		 
		importBuilder.setOutputConfig(customOutputConfig);
		//映射和转换配置结束

		/**
		 * 内置线程池配置，实现多线程并行数据导入功能，作业完成退出时自动关闭该线程池
		 */
		importBuilder.setParallel(true);//设置为多线程并行批量导入,false串行
		importBuilder.setQueue(10);//设置批量导入线程池等待队列长度
		importBuilder.setThreadCount(workThreads);//设置批量导入线程池工作线程数量，可通过系统属性workThreads配置
		importBuilder.setContinueOnError(true);//任务出现异常，是否继续执行作业：true（默认值）继续执行 false 中断作业执行
		importBuilder.setPrintTaskLog(true);

		/**
		 * 返回数据采集作业构建器
		 */
		return importBuilder;
	}

	/**
	 * 将参考表记录（origine）合并到匹配的采集记录中
	 * @param origine 参考表temptable查询到的记录
	 * @param datas 本批次采集到的记录集合
	 */
	private void mergeData(Record origine,List<Map> datas ) throws Exception {
		String userId = origine.getString("userId");
		for(Map commonRecord:datas){
			if(userId != null && userId.equals(commonRecord.get("userId"))){
				//将参考记录的所有字段合并到采集记录中，便于后续入库到宽表
				commonRecord.putAll(origine);
			}
		}
	}
}
