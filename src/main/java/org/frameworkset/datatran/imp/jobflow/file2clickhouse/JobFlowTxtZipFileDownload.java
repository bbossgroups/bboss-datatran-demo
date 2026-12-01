package org.frameworkset.datatran.imp.jobflow.file2clickhouse;
/**
 * Copyright 2025 bboss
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

import com.frameworkset.common.poolman.SQLExecutor;
import com.frameworkset.common.poolman.util.DBConf;
import com.frameworkset.common.poolman.util.SQLManager;
import org.frameworkset.spi.assemble.PropertiesContainer;
import org.frameworkset.spi.assemble.PropertiesUtil;
import org.frameworkset.tran.jobflow.*;
import org.frameworkset.tran.jobflow.builder.DatatranJobFlowNodeBuilder;
import org.frameworkset.tran.jobflow.builder.JobFlowBuilder;
import org.frameworkset.tran.jobflow.context.JobFlowExecuteContext;
import org.frameworkset.tran.jobflow.context.JobFlowNodeExecuteContext;
import org.frameworkset.tran.jobflow.context.NodeTriggerContext;
import org.frameworkset.tran.jobflow.listener.JobFlowListener;
import org.frameworkset.tran.jobflow.listener.JobFlowNodeListener;
import org.frameworkset.tran.jobflow.schedule.JobFlowScheduleConfig;
import org.frameworkset.tran.jobflow.script.TriggerScriptAPI;
import org.frameworkset.util.TimeUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * <p>Description: 工作流（JobFlow）综合示例：周期性调度执行一个包含两个数据采集节点的流程。</p>
 * <p>流程节点：</p>
 * <p>1、第一个节点从FTP服务器采集txt格式文件并写入数据库，执行完成后把处理的记录数写入流程上下文（key：handleFiles）；</p>
 * <p>2、第二个节点从FTP服务器采集xlsx格式文件并写入数据库，通过触发器判断handleFiles大于0时才执行。</p>
 * <p>同时演示了流程监听器（执行前加载参考数据、执行后清理目标表）和工作流调度策略的配置。</p>
 * @author biaoping.yin
 * @Date 2025/9/21
 */
public class JobFlowTxtZipFileDownload {
    private static Logger logger = LoggerFactory.getLogger(JobFlowTxtZipFileDownload.class);
    public static void main(String[] args){
        PropertiesContainer propertiesContainer = PropertiesUtil.getPropertiesContainer();
		int workThreads = propertiesContainer.getIntSystemEnvProperty("workThreads",10);
		//启动数据源test，用作增量状态库和数据采集目标库
		DBConf tempConf = new DBConf();
		tempConf.setPoolname("test");//用于验证ddl同步处理的数据源
		tempConf.setDriver("com.mysql.cj.jdbc.Driver");
		tempConf.setJdbcurl("jdbc:mysql://192.168.137.1:3306/pinpoint?allowPublicKeyRetrieval=true&useUnicode=true&characterEncoding=utf-8&useSSL=false&rewriteBatchedStatements=true");
		
		tempConf.setUsername("root");
		tempConf.setPassword("123456");
		tempConf.setValidationQuery("select 1");
		
		tempConf.setInitialConnections(5);
		tempConf.setMinimumSize(10);
		tempConf.setMaximumSize(10);
		tempConf.setUsepool(true);
		tempConf.setShowsql(true); 
	 
		//启动数据源
		boolean result = SQLManager.startPool(tempConf);
		
		//启动数据源test1，用作流程监听器中加载参考数据的查询库
		tempConf = new DBConf();
		tempConf.setPoolname("test1");//用于验证ddl同步处理的数据源
		tempConf.setDriver("com.mysql.cj.jdbc.Driver");
		tempConf.setJdbcurl("jdbc:mysql://192.168.137.1:3306/pinpoint?allowPublicKeyRetrieval=true&useUnicode=true&characterEncoding=utf-8&useSSL=false&rewriteBatchedStatements=true");
		
		tempConf.setUsername("root");
		tempConf.setPassword("123456");
		tempConf.setValidationQuery("select 1");
		
		tempConf.setInitialConnections(5);
		tempConf.setMinimumSize(10);
		tempConf.setMaximumSize(10);
		tempConf.setUsepool(true);
		tempConf.setShowsql(true);
		
		//启动数据源
		result = SQLManager.startPool(tempConf);
        /**
         * 1.定义工作流以及流程调度策略：流程启动后，延后5秒后开始执行，每隔30秒周期性调度执行
         */
        JobFlowBuilder jobFlowBuilder = new JobFlowBuilder();
        jobFlowBuilder.setJobFlowName("测试流程")
                .setJobFlowId("测试id");
        JobFlowScheduleConfig jobFlowScheduleConfig = new JobFlowScheduleConfig();
//        jobFlowScheduleConfig.setScheduleDate(TimeUtil.addDateHours(new Date(),2));//2小时后开始执行
        jobFlowScheduleConfig.setScheduleDate(TimeUtil.addDateSeconds(new Date(),5));//5秒后开始执行
//        jobFlowScheduleConfig.setScheduleEndDate(TimeUtil.addDates(new Date(),10));//10天后结束
//        jobFlowScheduleConfig.setScheduleEndDate(TimeUtil.addDateMinitues(new Date(),10));//2分钟后结束
        jobFlowScheduleConfig.setPeriod(30000L);
//        jobFlowScheduleConfig.setExecuteOneTime(true);
//        jobFlowScheduleConfig.setExecuteOneTimeSyn(true);
        jobFlowBuilder.setJobFlowScheduleConfig(jobFlowScheduleConfig);
		
		
		jobFlowBuilder.addJobFlowListener(new JobFlowListener() {
			@Override
			public void beforeStart(JobFlow jobFlow) {
				
			}
			
			@Override
			public void beforeExecute(JobFlowExecuteContext jobFlowExecuteContext) {
				//流程每次执行前，从test1数据源加载参考数据放入流程上下文，供各数据采集节点在数据加工阶段获取使用
				List<Map> datas = null;
				try {
					datas = SQLExecutor.queryListWithDBName(Map.class,"test1","select * from temptable");
				} catch (SQLException e) {
					throw new RuntimeException(e);
				}
				jobFlowExecuteContext.addContextData("data", datas);
			}
			
			@Override
			public void afterExecute(JobFlowExecuteContext jobFlowExecuteContext, Throwable throwable) {
				//流程每次执行完成后清理目标表，实现周期性的全量刷新
				try {
					SQLExecutor.deleteWithDBName("test","delete from test");
				} catch (SQLException e) {
					throw new RuntimeException(e);
				}
			}
			
			@Override
			public void afterEnd(JobFlow jobFlow) {
				
			}
		});
		
		/**
		 * 4.构建第一个任务节点：数据采集作业节点（采集txt文件并写入数据库）
		 */
		DatatranJobFlowNodeBuilder firstDatatranJobFlowNodeBuilder = new DatatranJobFlowNodeBuilder();
		
		
		/**
		 * 4.1设置数据采集作业构建函数
		 */
		firstDatatranJobFlowNodeBuilder.setImportBuilderFunction(jobFlowNodeExecuteContext -> {
			FtpExcelFile2DBDemo csvUserBehaviorImport = new FtpExcelFile2DBDemo();
			return csvUserBehaviorImport.buildImportBuilder(jobFlowNodeExecuteContext);
		});
		
		firstDatatranJobFlowNodeBuilder.addJobFlowNodeListener(new JobFlowNodeListener() {
			/**
			 * 作业工作流节点调度执行前拦截方法
			 *
			 * @param jobFlowNodeExecuteContext
			 */
			@Override
			public void beforeExecute(JobFlowNodeExecuteContext jobFlowNodeExecuteContext) {
				
			}
			
			/**
			 * 作业工作流节点调度执行完毕后执行方法
			 *
			 * @param jobFlowNodeExecuteContext
			 * @param throwable
			 */
			@Override
			public void afterExecute(JobFlowNodeExecuteContext jobFlowNodeExecuteContext, Throwable throwable) {
//				jobFlowNodeExecuteContext.addJobFlowContextData("halder");
				//
			}
			
			/**
			 * 作业工作流节点结束时拦截方法
			 *
			 * @param jobFlowNode
			 */
			@Override
			public void afterEnd(JobFlowNode jobFlowNode) {
				
			}
		});
		


        /**
         * 3.将第一个节点添加到工作流构建器
         */
//        jobFlowBuilder.addJobFlowNodeBuilder(firstDatatranJobFlowNodeBuilder);
		NodeTrigger firstNodeTrigger = new NodeTrigger();
		firstNodeTrigger.setTriggerScriptAPI(new TriggerScriptAPI() {
			@Override
			public boolean needTrigger(NodeTriggerContext nodeTriggerContext) throws Exception {
				//1. 扫描华为接口，判断14个地市数据是否就位，就位返回true，否则返回false
				boolean al = false;
				//上一节点处理的记录数大于0时触发本节点执行，否则不触发
				if(!al){
					return false;
				}
				else {
					return true;
				}
			}
		});
		jobFlowBuilder.addConditionJobFlowNodeBuilder( firstDatatranJobFlowNodeBuilder,firstNodeTrigger);
		


        /**
         * 4.构建第二个任务节点：数据采集作业节点
         */
        DatatranJobFlowNodeBuilder datatranJobFlowNodeBuilder = new DatatranJobFlowNodeBuilder();
        

        /**
         * 4.1设置数据采集作业构建函数
         */
        datatranJobFlowNodeBuilder.setImportBuilderFunction(jobFlowNodeExecuteContext -> {
			FtpExcelFile2CustomoutputDemo csvUserBehaviorImport = new FtpExcelFile2CustomoutputDemo();
			return csvUserBehaviorImport.buildImportBuilder(jobFlowNodeExecuteContext);
        });
		
		//4.2 为数据采集作业任务节点添加触发器：当上一节点处理的记录数（上下文key：handleFiles）大于0时，才触发本节点执行，否则不触发
		NodeTrigger parrelnewNodeTrigger = new NodeTrigger();
		parrelnewNodeTrigger.setTriggerScriptAPI(new TriggerScriptAPI() {
			@Override
			public boolean needTrigger(NodeTriggerContext nodeTriggerContext) throws Exception {
				Object handleFiles = nodeTriggerContext.getJobFlowExecuteContext().getContextData("handleFiles");
				//上一节点处理的记录数大于0时触发本节点执行，否则不触发
				if(handleFiles == null || ((Integer)handleFiles) <= 0){
					return false;
				}
				else {
					return true;
				}
			}
		});
		datatranJobFlowNodeBuilder.setNodeTrigger(parrelnewNodeTrigger);
        /**
         * 5 将第二个节点添加到工作流构建器
         */
        jobFlowBuilder.addJobFlowNodeBuilder(datatranJobFlowNodeBuilder);


        /**
         * 6 构建并启动工作流
         */
        JobFlow jobFlow = jobFlowBuilder.build();
        jobFlow.start();
//        
//        jobFlow.stop();
////
//        jobFlow.pause();
////        
//        jobFlow.consume();


    }
}
