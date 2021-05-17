
import org.apache.spark.launcher.SparkAppHandle;
import org.apache.spark.launcher.SparkLauncher;
import org.json.JSONObject;

import java.io.*;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;



public class JobManager {

    public String SPARK_HOME;//spark home路径
    public String MASTER;//master地址
    public String YARN_RESOURCEMANAGER_ADDRESS;//yarn资源管理地址
    public String EXECUTE_JAR_PATH;//执行jar路径
    public IndexSchema indexSchema;
    public Map<String, String> sparkConf;
    public List<String> sparkFiles;
    public String SPARK_MAIN_CLASS;
    public String DEPLOYMODE;

    public int maxThreadNum;//最大任务执行数
    public ConcurrentLinkedQueue<TaskInfo> linkedQueue;//任务队列
    public int minJobExecuteHour;//任务最小执行时间
    public int maxJobExecuteHour;//任务最大执行时间
    public String logFileDir;//log file文件的存放目录
    public BufferedWriter logWriter;
    public String fileName;

    public JobManager(Properties properties) throws IOException {

        //spark home
        this.SPARK_HOME = properties.getProperty("SPARK_HOME");//spark home

        //master
        this.MASTER = properties.getProperty("MASTER");//master

        this.DEPLOYMODE = properties.getProperty("DEPLOY_MODE","cluster");

        //yarn resource manager address
        this.YARN_RESOURCEMANAGER_ADDRESS = properties.getProperty("YARN_RESOURCEMANAGER_ADDRESS","");

        //执行jar包路径
        this.EXECUTE_JAR_PATH = properties.getProperty("EXECUTE_JAR_PATH");
        this.sparkConf = new HashMap<String,String>();
        for(Object a :properties.keySet()){
            String b = (String)a;
            if(b.startsWith("SPARK_CONF")){
                String[] value = properties.getProperty(b).split("=",2);
                this.sparkConf.put(value[0],value[1]);
            }
        }

        this.sparkFiles = new ArrayList<>();
        String SPARK_FILE = properties.getProperty("SPARK_FILE","");
        String[] splits = SPARK_FILE.split(",");
        for(String str:splits){
            this.sparkFiles.add(str);
        }

        //主程序
        this.SPARK_MAIN_CLASS = properties.getProperty("SPARK_MAIN_CLASS","");


        this.indexSchema = new IndexSchema(null);

        //加载index schema
        InputStream in = JobManager.class.getClassLoader().getResourceAsStream("es_schema.json");
        int len = in.available();
        byte[] bytes = new byte[len];
        in.read(bytes);
        in.close();
        String schemaJsonStr = new JSONObject(new String(bytes, "utf-8")).toString();
        JSONObject schemaJSON = new JSONObject(schemaJsonStr);
        this.indexSchema.parseEsSchema(schemaJSON);

        //最大任务执行数
        this.maxThreadNum = Integer.parseInt(properties.getProperty("MAX_EXECUTE_THREAD_NUM","4"));
        this.linkedQueue = new ConcurrentLinkedQueue<TaskInfo>();

        this.logFileDir = properties.getProperty("DATA_FILE_DIR","data");
        this.logWriter = null;
        this.fileName = getNowDate();
        this.maxJobExecuteHour = Integer.parseInt(properties.getProperty("MAX_JOB_EXECUTE_HOUR","22"));
        this.minJobExecuteHour = Integer.parseInt(properties.getProperty("MIN_JOB_EXECUTE_HOUR","9"));
    }

    /**
     * 获取当前日期
     * @return
     */
    private String getNowDate(){
        Date date=new Date();
        DateFormat format=new SimpleDateFormat("yyyyMMdd");
        String time=format.format(date);
        return time;
    }

    //做初始化的工作，例如，从文件中，将pending的任务重新加入到linkedQueue中
    public void initStart() throws Exception{

        Map<String,String> env = new HashMap<>();
//        env.put("SPARK_HOME","/appcom/spark-2.2.1");
//        env.put("SPARK_CONF_DIR","/appcom/spark-2.2.1-config");
//        env.put("JAVA_HOME","/usr/lib/jdk_1.8.0_111");
//        env.put("SCALA_HOME","/appcom/scala-2.11");

        //将logfile下的所有文件进行遍历，写入到一个新的文件中
        File destFile = new File(this.logFileDir, "DATA_"+this.fileName);
        //将数据写入到目标文件中
        initData(destFile);
        //以append的形式打开文件
        this.logWriter = new BufferedWriter(new OutputStreamWriter(
                new FileOutputStream(destFile, true)));

        for(int i=0;i<this.maxThreadNum;i++){
            new Thread(new Runnable() {
                @Override
                public void run() {
                    while(true){
                        //从队列中获取一个任务
                        try{
                            Calendar calendar = Calendar.getInstance();
                            int hour = calendar.get(Calendar.HOUR_OF_DAY);
                            //在这段时间里面，才能提交任务
                            if(hour>=minJobExecuteHour && hour<=maxJobExecuteHour){
                                TaskInfo taskInfo = linkedQueue.poll();
                                if(taskInfo!=null){
                                    //执行任务
                                    try{
                                        SparkLauncher sparkLauncher = new SparkLauncher(env)
                                                .setAppName("offline job:"+taskInfo.taskId)
                                                .setSparkHome(SPARK_HOME)
                                                .setMaster(MASTER)
                                                .setAppResource(EXECUTE_JAR_PATH)
                                                .setMainClass(SPARK_MAIN_CLASS)
                                                .addAppArgs(taskInfo.jobConf)
                                                .setDeployMode(DEPLOYMODE);

                                        for(Map.Entry<String,String> entry: sparkConf.entrySet()){
                                            sparkLauncher.setConf(entry.getKey(), entry.getValue());
                                        }

                                        for(String filepath: sparkFiles){
                                            sparkLauncher.addFile(filepath);
                                        }

                                        SparkAppHandle handler = sparkLauncher.startApplication();

                                        //获取appId
                                        //最多超时一分钟
                                        String appId = null;
                                        int count = 0;
                                        while(true){
//                                            System.out.println("id    "+handler.getAppId());
//                                            System.out.println("state "+handler.getState());
                                            if(handler.getAppId()!=null){
                                                appId = handler.getAppId();
                                                break;
                                            }

                                            try {
                                                Thread.sleep(1000);
                                            } catch (InterruptedException e) {
                                                e.printStackTrace();
                                            }
                                            count+=1;
                                            if(count>=300){//最多5分钟
                                                break;
                                            }
                                        }
                                        if(appId==null){
                                            //如果还没有获取到appid，则将该任务stop掉
                                            try{
                                                handler.stop();
                                            }catch (Exception e){
                                                e.printStackTrace();
                                            }
                                        }

                                        try{
                                            handler.disconnect();
                                        }catch (Exception e){
                                            e.printStackTrace();
                                        }

                                        if(appId==null){
                                            throw new IOException("提交任务超时");
                                        }

                                        //如果获取到了appId，则每隔2分钟获取任务的状态
                                        while(true){
                                            try{
                                                Thread.sleep(120000);
                                                String status = getJobStatus(appId);
                                                if(!"UNDEFINED".equals(status)){
                                                    //表示该任务执行完成
                                                    break;
                                                }
                                            }catch (Exception e){
                                                //ignore the result
                                            }
                                        }
                                        //到此，上一个任务执行完成了。可以接下一个任务进行处理了。
                                        //如果jobconfjson为null，则表示该任务完成
                                        saveToLog(taskInfo.taskId, null);
                                    }catch (Exception e2){
                                        e2.printStackTrace();
                                        //如果出错了，则将任务从新插入到队列中执行
                                        linkedQueue.add(taskInfo);
                                    }

                                }else{//如果队列中没有任务，则休息1分钟
                                    try{
                                        Thread.sleep(60000);//休息1分钟
                                    }catch (Exception e1){
                                        //ignore结果
                                    }
                                }
                            }else{
                                try{
                                    Thread.sleep(600000);//休息10分钟
                                }catch (Exception e1){
                                    //ignore结果
                                }
                            }
                        }catch (Exception e){
                            e.printStackTrace();
                        }
                    }
                }
            }).start();
        }

        System.out.println("启动了执行任务的线程....");
        //每天的凌晨2-3点将之前的数据合并到一个新的文件中
        new Thread(new Runnable() {
            @Override
            public void run() {
                boolean flag = true;
                while(true){
                    try{
                        Calendar calendar = Calendar.getInstance();
                        int hour = calendar.get(Calendar.HOUR_OF_DAY);
                        if(hour>=2 && hour<3 && flag){//每天将fileName之前的数据进行合并

                            File fileDir = new File(logFileDir);
                            File[] files = fileDir.listFiles(new FilenameFilter() {
                                @Override
                                public boolean accept(File dir, String name) {
                                    if(name.startsWith("DATA_")) return true;
                                    return false;
                                }
                            });
                            //根据文件的时间顺序排序
                            Arrays.sort(files, new Comparator<File>() {
                                @Override
                                public int compare(File o1, File o2) {
                                    return Integer.parseInt(o1.getName().split("_")[1])-Integer.parseInt(o2.getName().split("_")[1])>0?1:-1;
                                }
                            });

                            Map<String,Long> idTimeMap = new HashMap<String,Long>();
                            Map<String,String> idConfMap = new HashMap<String, String>();

                            //对每一个文件进行处理
                            int max = 19700101;
                            ArrayList<File> needToDelete = new ArrayList<>();
                            for(File file:files){
                                //将小于当前日期的文档进行合并，也就是历史文档数据
                                if(Integer.parseInt(file.getName().split("_")[1])>=Integer.parseInt(fileName)){
                                    continue;
                                }
                                //找出最大一个日期
                                if(Integer.parseInt(file.getName().split("_")[1])>max){
                                    max = Integer.parseInt(file.getName().split("_")[1]);
                                }
                                needToDelete.add(file);
                                BufferedReader reader = new BufferedReader(new FileReader(file));
                                String line = null;
                                while((line=reader.readLine())!=null){
                                    try{
                                        JSONObject object = new JSONObject(line);
                                        String id = object.getString("id");//任务id号
                                        long time = object.getLong("time");
                                        if(!object.has("done")){
                                            idTimeMap.put(id, time);
                                            idConfMap.put(id, object.getString("conf"));
                                        }else{//如果该任务完成，则从里面删除，如果完成时间大于插入时间，表示该任务完成
                                            if(time>idTimeMap.get(id)){
                                                idTimeMap.remove(id);//删除
                                                idConfMap.remove(id);//删除
                                            }
                                        }
                                    }catch (Exception e){
                                        System.out.println("有一条数据出问题了："+line);
                                        e.printStackTrace();
                                    }
                                }
                            }

                            //将结果按照插入顺序，从新写入到一个临时文件中
                            List<Map.Entry<String,Long>> idTimelist = idTimeMap.entrySet().stream()
                                    .sorted((entry1, entry2) -> entry1.getValue().compareTo(entry2.getValue()))
                                    .collect(Collectors.toList());

                            File tmpFile = new File(logFileDir,"DATA_"+max+"_w");
                            BufferedWriter writer = new BufferedWriter(new FileWriter(tmpFile));
                            for(Map.Entry<String, Long> entry: idTimelist){
                                String id = entry.getKey();
                                long time = entry.getValue();
                                if(idConfMap.containsKey(id)){
                                    JSONObject object = new JSONObject();
                                    object.put("time",time);
                                    object.put("id", id);
                                    object.put("conf",idConfMap.get(id));
                                    writer.write(object.toString()+"\n");
                                }
                            }
                            writer.flush();
                            writer.close();

                            //重命名到一个新的文件中
                            for(File file:needToDelete){
                                file.delete();//删除历史数据
                            }
                            //写入到最大文件中
                            tmpFile.renameTo(new File(logFileDir, "DATA_"+max));
                            flag = false;//表示做过一次了，不再做了
                        }else{
                            try{
                                Thread.sleep(3600000);
                            }catch (Exception e){
                                //休息一个小时
                            }
                            flag = true;
                        }
                    }catch (Exception e){
                        e.printStackTrace();
                    }
                }

            }
        }).start();
        System.out.println("启动了文件合并后台线程....");
    }

    /**
     * 将历史数据写入到destFile文件中，初始化数据
     */
    public synchronized void initData(File destFile) throws Exception{
        File fileDir = new File(this.logFileDir);
        if(fileDir.exists()){
            File[] files = fileDir.listFiles(new FilenameFilter() {
                @Override
                public boolean accept(File dir, String name) {
                    if(name.startsWith("DATA_")) return true;
                    return false;
                }
            });
            //根据文件的时间顺序排序
            Arrays.sort(files, new Comparator<File>() {
                @Override
                public int compare(File o1, File o2) {
                    return Integer.parseInt(o1.getName().split("_")[1])-Integer.parseInt(o2.getName().split("_")[1])>0?1:-1;
                }
            });
            Map<String,Long> idTimeMap = new HashMap<String,Long>();
            Map<String,String> idConfMap = new HashMap<String, String>();
            //对每一个文件进行处理
            for(File file:files){
                BufferedReader reader = new BufferedReader(new FileReader(file));
                String line = null;
                while((line=reader.readLine())!=null){
                    try{
                        JSONObject object = new JSONObject(line);
                        String id = object.getString("id");//任务id号
                        long time = object.getLong("time");
                        if(!object.has("done")){
                            idTimeMap.put(id, time);
                            idConfMap.put(id, object.getString("conf"));
                        }else{//如果该任务完成，则从里面删除，如果完成时间大于插入时间，表示该任务完成
                            if(time>idTimeMap.get(id)){
                                idTimeMap.remove(id);//删除
                                idConfMap.remove(id);//删除
                            }
                        }
                    }catch (Exception e){
                        e.printStackTrace();
                    }
                }
            }
            //将结果按照插入顺序，从新写入到一个临时文件中
            List<Map.Entry<String,Long>> idTimelist = idTimeMap.entrySet().stream()
                    .sorted((entry1, entry2) -> entry1.getValue().compareTo(entry2.getValue()))
                    .collect(Collectors.toList());

            //先写入到临时文件中，写入到目标文件中
            File tmpFile = new File(logFileDir, "DATA_"+this.fileName+"_w");
            BufferedWriter writer = new BufferedWriter(new FileWriter(tmpFile));
            for(Map.Entry<String, Long> entry: idTimelist){
                String id = entry.getKey();
                long time = entry.getValue();
                if(idConfMap.containsKey(id)){
                    JSONObject object = new JSONObject();
                    object.put("time",time);
                    object.put("id", id);
                    object.put("conf",idConfMap.get(id));
                    writer.write(object.toString()+"\n");
                    //将任务写入到队列中
                    this.linkedQueue.add(new TaskInfo(id, idConfMap.get(id)));
                }
            }
            writer.flush();
            writer.close();
            for(File file:files){
                file.delete();//删除历史数据
            }
            tmpFile.renameTo(destFile);//将文档写入到目标文件中

        }else{
            fileDir.mkdirs();
        }
    }

    /**
     * 将数据写入到log文件中
     * @param jobId
     * @param jobConfJson
     * @throws IOException
     */
    public synchronized void saveToLog(String jobId, String jobConfJson) throws IOException {
        if(!getNowDate().equals(this.fileName)){//如果不是作新的文件，则将
            this.logWriter.flush();
            this.logWriter.close();
            //将之前的文件关闭，重新起一个新的文件
            this.fileName = getNowDate();
            File destFile = new File(this.logFileDir, "DATA_"+this.fileName);
            //以append的形式打开文件
            this.logWriter = new BufferedWriter(new OutputStreamWriter(
                    new FileOutputStream(destFile, true)));
        }
        long time = System.currentTimeMillis();
        JSONObject object = new JSONObject();
        object.put("time",time);
        object.put("id", jobId);
        if(jobConfJson!=null){//插入任务完成
            object.put("conf",jobConfJson);
        }else{//完成任务
            object.put("done",true);
        }
        //将数据写入到logfile文件中
        this.logWriter.write(object.toString()+"\n");
        this.logWriter.flush();
    }

    public void submitJob(String jobId, String jobConfJson) throws IOException {
        TaskInfo taskInfo = new TaskInfo(jobId, jobConfJson);
        saveToLog(jobId, jobConfJson);
        linkedQueue.add(taskInfo);//增加任务，并将任务写入到文件中
    }

    public String getJobStatus(String appIdStr){
        Configuration cf = new Configuration();
//        cf.set("yarn.resourcemanager.address", this.YARN_RESOURCEMANAGER_ADDRESS);
        YarnClient yarnClient = YarnClient.createYarnClient();
        yarnClient.init(cf);
        yarnClient.start();
        ApplicationReport report = null;
        try {
            report = yarnClient.getApplicationReport(ConverterUtils.toApplicationId(appIdStr));
        } catch (Exception e) {
            e.printStackTrace();
        }
        String state = null;
        if(report!=null){
            // 最终状态
            FinalApplicationStatus status = report.getFinalApplicationStatus();
            state = status.name();
        }
        yarnClient.stop();

        return state;
    }

    public boolean killJob(String appIdStr){
        Configuration cf = new Configuration();
//        cf.set("yarn.resourcemanager.address", this.YARN_RESOURCEMANAGER_ADDRESS);
        YarnClient yarnClient = YarnClient.createYarnClient();
        yarnClient.init(cf);
        yarnClient.start();
        boolean killed = true;
        try {
            // 根据应用id，杀死应用
            yarnClient.killApplication(ConverterUtils.toApplicationId(appIdStr));
        } catch (Exception e) {
            e.printStackTrace();
            killed = false;
        }

        // 关闭yarn客户端
        yarnClient.stop();
        return killed;
    }

    public boolean stop(String appIdStr) {
        String command = "yarn application -kill "+appIdStr;
        try {
            Process process = Runtime.getRuntime().exec(command);
            process.waitFor();
        } catch (IOException | InterruptedException e) {
            e.printStackTrace();
            return false;
        }
        System.out.println(command);
        return true;
    }

    public String status(String appIdStr) {
        String command = "yarn application -status "+appIdStr;
        String s;
        InputStream fis = null;
        String state = null;
        try {
            Process process = Runtime.getRuntime().exec(command);
            fis = process.getInputStream();
            BufferedReader bufferedReader = new BufferedReader(new InputStreamReader(fis));
            while((s=bufferedReader.readLine()) != null) {
                if(s.indexOf("Final-State")>=0){//如果找到了Final-state
                    state = s.split(":")[1].trim();
                }
            }
            process.waitFor();
        } catch (IOException | InterruptedException e) {
            e.printStackTrace();
        } finally {
            try {
                fis.close();
            } catch (IOException e) {
                 e.printStackTrace();
            }
        }
        System.out.println(command);
        return state;
    }


    public static void main_test(String[] args) throws IOException {

        String filename = args[0];
        Properties properties = new Properties();
        properties.load(new FileInputStream(filename));

        String operator = args[1];

        JobManager jobManager = new JobManager(properties);
        if(operator.equals("submit")){
            String jobId = args[2];
            String jobConf = args[3];
            jobManager.submitJob(jobId, jobConf);
//            System.out.println();
        }else if(operator.equals("status")){
            String id = args[2];
            System.out.println(jobManager.getJobStatus(id));
        }else if(operator.equals("kill")){
            String id = args[2];
            System.out.println(jobManager.killJob(id));
        }
    }

    public static void main(String[] args) throws IOException {
        Properties properties = new Properties();
        properties.load(new FileReader(""));
//        System.out.println(properties.keySet());
        for(Object a :properties.keySet()){
            String b = (String)a;
            if(b.startsWith("SPARK_CONF")){
                String[] value = properties.getProperty(b).split("=",2);

                System.out.println(value[0]+"-->"+value[1]);
            }

        }
    }

}
