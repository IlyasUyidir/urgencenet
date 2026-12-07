import org.apache.spark.graphx._
import spark.implicits._

val t0 = System.nanoTime
val vdf = spark.read.parquet("/work/graph/vertices").filter($"type" === "facility")
val edf = spark.read.parquet("/work/graph/edges").filter($"relationship" === "TRANSFERRED_TO")

// numeric unique VertexId for each facility
val vtx = vdf.select($"id", $"hospital_group").rdd
  .map(r => (r.getString(0), r.getString(1))).zipWithIndex
  .map { case ((fid, grp), i) => (i, (fid, grp)) }
val idMap = vtx.map { case (i, (fid, _)) => (fid, i) }.collect.toMap
val rev = idMap.map { case (k, v) => (v, k) }
val bm = spark.sparkContext.broadcast(idMap)

// one edge per transfer: the number of parallel edges = the weight
val edges = edf.select($"src", $"dst").rdd
  .map(r => Edge(bm.value(r.getString(0)), bm.value(r.getString(1)), 1L))
val graph = Graph(vtx, edges).cache()

// whole-graph degrees (to compare with GraphFrames)
println("=== GraphX whole graph: top in-degrees ===")
graph.inDegrees.map { case (i, d) => (rev(i), d) }.sortBy(-_._2).take(5).foreach(println)
println("=== GraphX whole graph: top out-degrees ===")
graph.outDegrees.map { case (i, d) => (rev(i), d) }.sortBy(-_._2).take(5).foreach(println)

// per hospital group: degrees, connected components, PageRank
val groups = vtx.map(_._2._2).distinct.collect
val perGroup = groups.map { g =>
  val sub = graph.subgraph(vpred = (_, a) => a._2 == g).cache()
  val ids  = sub.vertices.map { case (i, (fid, grp)) => (i, fid, grp) }.toDF("vid", "facility_id", "hospital_group")
  val din  = sub.inDegrees.toDF("vid", "in_degree")
  val dout = sub.outDegrees.toDF("vid", "out_degree")
  val cc   = sub.connectedComponents().vertices.toDF("vid", "component")
  val pr   = sub.pageRank(0.0001).vertices.toDF("vid", "pagerank")
  ids.join(din, Seq("vid"), "left").join(dout, Seq("vid"), "left")
     .join(cc, "vid").join(pr, "vid").na.fill(0)
}
val all = perGroup.reduce(_ union _).drop("vid").cache()
all.orderBy($"hospital_group", $"pagerank".desc).show(45, false)
all.write.mode("overwrite").partitionBy("hospital_group").parquet("/work/graph/graphx_metrics")
println(s"GraphX total time: ${(System.nanoTime - t0) / 1e9} s")
sys.exit(0)
