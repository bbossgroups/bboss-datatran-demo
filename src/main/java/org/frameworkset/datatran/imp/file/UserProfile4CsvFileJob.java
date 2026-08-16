package org.frameworkset.datatran.imp.file;

import com.frameworkset.common.poolman.util.DBConf;
import org.frameworkset.spi.assemble.PropertiesContainer;
import org.frameworkset.spi.assemble.PropertiesUtil;
import org.frameworkset.tran.DataRefactor;
import org.frameworkset.tran.DataStream;
import org.frameworkset.tran.ExportResultHandler;
import org.frameworkset.tran.ImportStartAction;
import org.frameworkset.tran.config.ImportBuilder;
import org.frameworkset.tran.context.Context;
import org.frameworkset.tran.context.ImportContext;
import org.frameworkset.tran.input.csv.CSVFileConfig;
import org.frameworkset.tran.input.file.FileConfig;
import org.frameworkset.tran.input.file.FileFilter;
import org.frameworkset.tran.input.file.FilterFileInfo;
import org.frameworkset.tran.metrics.TaskMetrics;
import org.frameworkset.tran.plugin.db.output.DBOutputConfig;
import org.frameworkset.tran.plugin.file.input.CSVFileInputConfig;
import org.frameworkset.tran.schedule.CallInterceptor;
import org.frameworkset.tran.schedule.TaskContext;
import org.frameworkset.tran.task.TaskCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UserProfile4CsvFileJob  {

    private static Logger logger = LoggerFactory.getLogger(UserProfile4CsvFileJob.class);

    private static final String JOB_ID = "JOB_NAME_USER_PROFILE_CSV_FILE_JOB_ID";
    private static final String JOB_NAME = "JOB_NAME_USER_PROFILE_CSV_FILE_JOB_NAME";

    private String fileDir;
    public static void main(String[] args) {
        UserProfile4CsvFileJob userProfile4CsvFileJob = new UserProfile4CsvFileJob();
        userProfile4CsvFileJob.run();
    }
    public void run() {
        logger.info("UserProfile4CsvFileJob started.");
        this.initConfigParam();
        ImportBuilder importBuilder = new ImportBuilder();
        try {

            importBuilder.setJobId(JOB_ID).setJobName(JOB_NAME);
            importBuilder.setBatchSize(1000)//设置批量入库的记录数
                    .setFetchSize(1000);//设置按批读取文件行数
            //设置源数据输入操作
            CSVFileInputConfig config = new CSVFileInputConfig();
            config.setDisableScanNewFiles(true);
            CSVFileConfig csvFileConfig = new CSVFileConfig();
            csvFileConfig.setFileFilter(new FileFilter() {//指定ftp文件筛选规则
                        @Override
                        public boolean accept(FilterFileInfo fileInfo, //Ftp文件名称
                                              FileConfig fileConfig) {
                            String name = fileInfo.getFileName();
                            //判断是否采集文件数据，返回true标识采集，false 不采集，business_fans_mobile_20250815_QL.csv
                            boolean nameMatch = name.endsWith(".csv");
                            if(nameMatch){
                                return true;
                            } else {
                                return false;
                            }
                        }
                    })
                    .setSourcePath(fileDir);//指定目录
            //字段映射
            csvFileConfig.addCellMapping(0, "MOBILE");
            csvFileConfig.addCellMapping(1, "EVENT_TIME");
            csvFileConfig.addCellMapping(2, "LABEL");
            csvFileConfig.setSkipHeaderLines(1);
            config.addConfig(csvFileConfig);
            config.setEnableMeta(true);
            importBuilder.setInputConfig(config);

            // 输出
            DBOutputConfig dbOutputConfig = new DBOutputConfig();
            dbOutputConfig.setDbName("test")
                    .setDbDriver("com.mysql.cj.jdbc.Driver") //数据库驱动程序，必须导入相关数据库的驱动jar包
                    .setDbUrl("jdbc:mysql://localhost:3306/bboss?useUnicode=true&allowPublicKeyRetrieval=true&characterEncoding=utf-8&useSSL=false&rewriteBatchedStatements=true")
                    .setDbUser("root")
                    .setDbPassword("123456")
                    .setValidateSQL("select 1")
                    .setUsePool(true)//是否使用连接池
                    .setMaxWait(300000).setShowSql(true)
                    .setConnectionTimeout(200000)
                    .setBalance(DBConf.BALANCE_RANDOM)
                    .setEnableBalance(true)
                    .setSqlFilepath("sql.xml")
                    .setSqlName("insertSql");

            importBuilder.setOutputConfig(dbOutputConfig);
            //在任务数据抽取之前做一些初始化处理，例如：通过删表来做初始化操作
            importBuilder.setImportStartAction(new ImportStartAction() {
                /**
                 * 所有初始化操作完成后，导出数据之前执行的操作
                 * @param importContext
                 */
                @Override
                public void afterStartAction(ImportContext importContext) {
                }
                /**
                 * 初始化之前执行的处理操作，比如后续初始化操作、数据处理过程中依赖的资源初始化
                 * @param importContext
                 */
                @Override
                public void startAction(ImportContext importContext) {
                }
            });

            //设置任务执行拦截器，可以添加多个，定时任务每次执行的拦截器
            importBuilder.addCallInterceptor(new CallInterceptor() {
                /**
                 * 每次定时执行任务时进行的操作
                 * @param taskContext
                 */
                @Override
                public void preCall(TaskContext taskContext) {
                }

                @Override
                public void afterCall(TaskContext taskContext) {
                    logger.info("afterCall");
                }

                @Override
                public void throwException(TaskContext taskContext, Throwable e) {
                    logger.info("throwException",e);
                }
            });

            //设置源数据加工操作,指标分析之前执行
            importBuilder.setDataRefactor(new DataRefactor() {
                @Override
                public void refactor(Context context) throws Exception {
                }
            });

            /**
             * 内置线程池配置，实现多线程并行数据导入功能，作业完成退出时自动关闭该线程池
             */
            importBuilder.setParallel(true);//设置为多线程并行批量导入,false串行
            importBuilder.setQueue(10);//设置批量导入线程池等待队列长度
            importBuilder.setThreadCount(5);//设置批量导入线程池工作线程数量
            importBuilder.setContinueOnError(true);//任务出现异常，是否继续执行作业：true（默认值）继续执行 false 中断作业执行
            importBuilder.setPrintTaskLog(true); //可选项，true 打印任务执行日志（耗时，处理记录数） false 不打印，默认值false

            importBuilder.setExportResultHandler(new ExportResultHandler<String>() {
                @Override
                public void success(TaskCommand<String> taskCommand, String result) {
                    TaskMetrics taskMetrics = taskCommand.getTaskMetrics();
                    logger.info(taskMetrics.toString());
                }

                @Override
                public void error(TaskCommand<String> taskCommand, String result) {
                    TaskMetrics taskMetrics = taskCommand.getTaskMetrics();
                    logger.info(taskMetrics.toString());
                }

                @Override
                public void exception(TaskCommand<String> taskCommand, Throwable exception) {
                    TaskMetrics taskMetrics = taskCommand.getTaskMetrics();
                    logger.info(taskMetrics.toString());
                }


            });
            DataStream dataStream = importBuilder.builder();
            dataStream.execute();
        } catch (Exception e) {
            logger.error("",e);
        }



        logger.info("UserProfile4CsvFileJob end");
    }

    private void initConfigParam() {
        PropertiesContainer propertiesContainer = PropertiesUtil.getPropertiesContainer();
        String job = "userProfile4CsvFileJob";
        fileDir = propertiesContainer.getSystemEnvProperty(job+".fileDir", "C:/data/csvlocal");
    }

}
