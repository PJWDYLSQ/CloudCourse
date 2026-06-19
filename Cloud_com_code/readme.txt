代码说明：
大部分代码是在华为云控制台CEE中的cloudshell执行的，本地不一定成功
1.part_1 为第一部分代码，其中backend,fronted，docker-compose.yml为镜像上传的相关代码，k8s-yaml为集群的相关代码。
2.part_2 为第二部分代码，我选择的是方向A
  1）Dockerfile为上传自己的spark镜像文件，还有相关的一些配置文件
  2）wordcount.py为A-0环境部署所用的代码
  3）analysis.py为A-1数据清洗所用代码
  4）query.py为A-2统计分析所用代码
  5）pandas_timing.py与spark_timing.py为A-3性能对比与 Amdahl 分析所用脚本代码
  6）performance为性能对比主机执行直观对比性能并生成图形代码及结果图
3.additional_part为附加题部分代码
  1）ci-cd.yml为github工作流文件