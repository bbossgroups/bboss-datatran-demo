package org.frameworkset.datatran.imp.custom;
/**
 * Copyright 2022 bboss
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

import com.frameworkset.util.SimpleStringUtil;
import org.frameworkset.tran.CommonRecord;
import org.frameworkset.tran.DataRefactor;
import org.frameworkset.tran.DataStream;
import org.frameworkset.tran.ExportResultHandler;
import org.frameworkset.tran.config.ImportBuilder;
import org.frameworkset.tran.context.Context;
import org.frameworkset.tran.metrics.TaskMetrics;
import org.frameworkset.tran.plugin.custom.input.CustomAsynDataGenerator;
import org.frameworkset.tran.plugin.custom.input.CustomInputConfig;
import org.frameworkset.tran.plugin.custom.output.CustomOutPut;
import org.frameworkset.tran.plugin.custom.output.CustomOutputConfig;
import org.frameworkset.tran.schedule.CallInterceptor;
import org.frameworkset.tran.schedule.TaskContext;
import org.frameworkset.tran.task.TaskCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * <p>Description: localdatetime类型，纳秒级精度增量同步案例</p>
 * <p></p>
 * <p>Copyright (c) 2020</p>
 * @Date 2022/7/1
 * @author biaoping.yin
 * @version 1.0
 */
public class Custom2CustomAsynDemo {
	private static Logger logger = LoggerFactory.getLogger(Custom2CustomAsynDemo.class);
	public static void main(String[] args) throws InterruptedException {


		ImportBuilder importBuilder = new ImportBuilder() ;
		importBuilder.setBatchSize(10);
		importBuilder.setFetchSize(10);
		//定义自定义输入插件配置
		CustomInputConfig customInputConfig = new CustomInputConfig();
		//设置异步数据生成器
		customInputConfig.setCustomAsynDataGenerator(new CustomAsynDataGenerator());
		importBuilder.setInputConfig(customInputConfig);
        //自己处理数据
        CustomOutputConfig customOutputConfig = new CustomOutputConfig();
        customOutputConfig.setCustomOutPut(new CustomOutPut() {
            @Override
            public void handleData(TaskContext taskContext, List<CommonRecord> datas) {

                //You can do any thing here for datas
                for(CommonRecord record:datas){
                    Map<String,Object> data = record.getDatas();
                    logger.info(SimpleStringUtil.object2json(data));
//                    logger.info(SimpleStringUtil.object2json(record.getMetaDatas()));

                }
            }
        });
        importBuilder.setOutputConfig(customOutputConfig);

		importBuilder
//
				.setPrintTaskLog(true) //可选项，true 打印任务执行日志（耗时，处理记录数） false 不打印，默认值false
				;  //可选项,批量导入es的记录数，默认为-1，逐条处理，> 0时批量处理


//
//		//设置任务执行拦截器，可以添加多个，定时任务每次执行的拦截器
		importBuilder.addCallInterceptor(new CallInterceptor() {
			@Override
			public void preCall(TaskContext taskContext) {
				System.out.println("preCall");
			}

			@Override
			public void afterCall(TaskContext taskContext) {
				System.out.println("afterCall");
			}

			@Override
			public void throwException(TaskContext taskContext, Throwable e) {
				System.out.println("throwException");
			}
		});
 

		//映射和转换配置开始

		/**
		 * 重新设置es数据结构
		 */
		importBuilder.setDataRefactor(new DataRefactor() {
			public void refactor(Context context) throws Exception  { 
				context.addFieldValue("newCollecttime",new Date());//添加采集时间
			}
		});
		//映射和转换配置结束

		/**
		 * 内置线程池配置，实现多线程并行数据导入功能，作业完成退出时自动关闭该线程池
		 */
		importBuilder.setParallel(true);//设置为多线程并行批量导入,false串行
		importBuilder.setQueue(10);//设置批量导入线程池等待队列长度
		importBuilder.setThreadCount(50);//设置批量导入线程池工作线程数量
		importBuilder.setContinueOnError(true);//任务出现异常，是否继续执行作业：true（默认值）继续执行 false 中断作业执行

		importBuilder.setExportResultHandler(new ExportResultHandler<String>() {
			@Override
			public void success(TaskCommand<String> taskCommand, String result) {
				TaskMetrics taskMetrics = taskCommand.getTaskMetrics();
				logger.debug(taskMetrics.toString());
				logger.debug(result);
			}

			@Override
			public void error(TaskCommand<String> taskCommand, String result) {
				TaskMetrics taskMetrics = taskCommand.getTaskMetrics();
				logger.debug(taskMetrics.toString());
				logger.debug(result);
			}

			@Override
			public void exception(TaskCommand<String> taskCommand, Throwable exception) {
				TaskMetrics taskMetrics = taskCommand.getTaskMetrics();
				logger.debug(taskMetrics.toString());
			}


		});
		//启动数据导入任务
		Thread dataStreamThread = new Thread(new Runnable() {
			@Override
			public void run() {
				DataStream dataStream = importBuilder.builder();
				dataStream.execute();//执行导入操作
			}
		});
		dataStreamThread.start();
	 
		
		//模拟异步生成数据
		Thread dataGenThread = new Thread(new Runnable() {
			@Override
			public void run() {
				int count = 0;
				do{
					List<Map<String, Object>> datas = new ArrayList<>();
					for(int i = 0;i < 1000;i ++){
						Map<String, Object> data = new java.util.HashMap<>();
						data.put("id", i);
						data.put("name", "name-" + i);
						datas.add(data);
					}
					//批量推送数据
					customInputConfig.appendDatas(datas);
					Map<String, Object> data = new java.util.HashMap<>();
					data.put("id", 10000);
					data.put("name", "s-name-10000" );
					//单条推送数据
					customInputConfig.appendData(data);
					
					count ++;
					try {
						Thread.sleep(1000);
					} catch (InterruptedException e) {
						e.printStackTrace();
					}
					if(count == 100){
						break;
					}
				}while (true);
			}
		},"dataGenThread");
		dataGenThread.start();
		
		dataStreamThread.join();
	}
}
