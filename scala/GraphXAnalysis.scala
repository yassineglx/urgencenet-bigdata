// Partie 6 (GraphX) : degrés, composantes connexes et PageRank pondéré, par groupe hospitalier.
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

case class FacilityMetrics(scope: String, facility_id: String, in_degree: Int, out_degree: Int,
    component: String, pagerank_weighted: Double, pagerank_unweighted: Double, hospital_group: String)

object GraphXAnalysis {
  val Damping = 0.85

  /** PageRank pondéré (somme = 1). Le pageRank intégré de GraphX ignore l'attribut des arêtes :
    * chaque sommet répartit ici son rang au prorata du volume de transferts sortants. */
  def weightedPageRank(graph: Graph[String, Double], tol: Double = 1e-10): Map[VertexId, Double] = {
    val n = graph.numVertices.toDouble
    val outWeight = graph.aggregateMessages[Double](c => c.sendToSrc(c.attr), _ + _)
    val shares = graph.outerJoinVertices(outWeight)((_, _, w) => w.getOrElse(0.0))
      .mapTriplets(t => t.attr / t.srcAttr)
      .triplets.map(t => (t.srcId, t.dstId, t.attr)).collect()
    val ids = graph.vertices.map(_._1).collect()
    val sinks = ids.toSet -- shares.map(_._1)
    var rank = ids.map(_ -> 1.0 / n).toMap
    var delta = 1.0
    while (delta > tol) {
      val dangling = sinks.toSeq.map(rank).sum / n
      val received = shares.groupBy(_._2).map { case (d, es) => d -> es.map(e => rank(e._1) * e._3).sum }
      val next = ids.map(v => v -> ((1 - Damping) / n + Damping * (received.getOrElse(v, 0.0) + dangling))).toMap
      delta = ids.map(v => math.abs(next(v) - rank(v))).sum
      rank = next
    }
    rank
  }

  def builtin(graph: Graph[String, Double]): Map[VertexId, Double] = {
    val pr = graph.pageRank(1e-9).vertices.collect().toMap
    val sum = pr.values.sum
    pr.map { case (v, r) => v -> r / sum }
  }

  def main(args: Array[String]): Unit = {
    val base = args(0)
    val spark = SparkSession.builder.appName("UrgenceNet-Part6-GraphX").getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("ERROR")

    val facilities = spark.read.parquet(s"$base/vertices").where("type = 'facility'")
      .select("id", "hospital_group").as[(String, String)].collect().sorted
    val toLong = facilities.map(_._1).zipWithIndex.map { case (id, i) => id -> (i + 1L) }.toMap
    val toId = toLong.map(_.swap)
    val groupOf = facilities.toMap
    val transfers = spark.read.parquet(s"$base/edges").where("relationship = 'TRANSFERRED_TO'")
      .select("src", "dst").as[(String, String)].collect().toSeq

    println(s"Spark ${spark.version} | Scala ${scala.util.Properties.versionNumberString}")

    def analyse(scope: String, ids: Seq[String]): Seq[FacilityMetrics] = {
      val keep = ids.toSet
      val vertices: RDD[(VertexId, String)] = spark.sparkContext.parallelize(ids.map(i => (toLong(i), i)), 4)
      val scoped = transfers.filter { case (s, d) => keep(s) && keep(d) }
      // Multigraphe : une arête par transfert. Graphe pondéré : une arête par paire, poids = volume.
      val multi: Graph[String, Double] = Graph(vertices,
        spark.sparkContext.parallelize(scoped.map { case (s, d) => Edge(toLong(s), toLong(d), 1.0) }, 4)).cache()
      val weighted: Graph[String, Double] = Graph(vertices, spark.sparkContext.parallelize(
        scoped.groupBy(identity).map { case ((s, d), es) => Edge(toLong(s), toLong(d), es.size.toDouble) }.toSeq, 4)).cache()
      multi.numVertices; multi.numEdges; weighted.numEdges

      val t0 = System.nanoTime()
      val in = multi.inDegrees.collect().toMap
      val out = multi.outDegrees.collect().toMap
      val secs = (System.nanoTime() - t0) / 1e9
      val cc = weighted.connectedComponents().vertices.collect().toMap
      val pr = weightedPageRank(weighted)
      val prUnweighted = builtin(weighted)
      // Contrôle : sur le multigraphe, les arêtes parallèles donnent le même poids aux volumes.
      val prMulti = builtin(multi)
      val diff = pr.keys.map(v => math.abs(pr(v) - prMulti(v))).max
      val shift = pr.keys.map(v => math.abs(pr(v) - prUnweighted(v))).max
      println(f"GRAPHX scope=$scope sommets=${ids.size} transferts=${scoped.size} paires=${weighted.numEdges} " +
        f"composantes=${cc.values.toSet.size} temps_degres_s=$secs%.2f somme_pagerank=${pr.values.sum}%.6f " +
        f"ecart_max_vs_multigraphe=$diff%.2e ecart_max_vs_non_pondere=$shift%.4f")
      ids.map { i =>
        val v = toLong(i)
        FacilityMetrics(scope, i, in.getOrElse(v, 0), out.getOrElse(v, 0), toId(cc(v)), pr(v), prUnweighted(v), groupOf(i))
      }
    }

    val byGroup = facilities.groupBy(_._2).toSeq.sortBy(_._1).map { case (g, fs) => analyse(g, fs.map(_._1).toSeq) }
    val network = analyse("RESEAU", facilities.map(_._1).toSeq)
    val rows = (byGroup.flatten ++ network).toDF()
    rows.repartition($"hospital_group").write.mode("overwrite").partitionBy("hospital_group")
      .parquet(s"$base/graphx_metrics")
    rows.where("scope <> 'RESEAU'").orderBy($"hospital_group", $"pagerank_weighted".desc).show(40, false)
    spark.stop()
  }
}
