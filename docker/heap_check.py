import sys

sys.path.append("/opt/voltpredict")
from jobs.common import spark as SP

s = SP.get_spark("heapcheck")
jvm = s._jvm
mb = jvm.java.lang.Runtime.getRuntime().maxMemory() / 1024 / 1024
print("maxHeapMB", int(mb))
print("conf driver", s.conf.get("spark.driver.memory"))
print("submit opts", __import__("os").getenv("SPARK_SUBMIT_OPTS"))
s.stop()
