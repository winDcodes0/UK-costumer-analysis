package com.ecommerce

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import java.io.File

case class VertexData(name: String, vertexType: String)
case class EdgeData(weight: Double, quantity: Int, revenue: Double)

object GraphXAnalysis {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("INT315-GraphX-Analysis")
      .master("local[*]")
      .config("spark.driver.memory", "1g")
      .config("spark.executor.memory", "1g")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    val projectDir = if (args.length > 0) args(0) else "/home/tapis/INT315_PROJECT"
    val edgesPath = s"$projectDir/output/graphx/edges.csv"
    val verticesPath = s"$projectDir/output/graphx/vertices.csv"
    val outDir = s"$projectDir/output/graphx"

    println(s"Loading graph from $edgesPath and $verticesPath ...")

    // Read vertices from CSV using Spark SQL
    import spark.implicits._
    val verticesDF = spark.read.option("header", "true").csv(verticesPath)
    val verticesRDD: RDD[(VertexId, VertexData)] = verticesDF.rdd.map { row =>
      val id = row.getAs[String]("id").toLong
      val name = Option(row.getAs[String]("name")).getOrElse("Unknown")
      val vType = Option(row.getAs[String]("type")).getOrElse("unknown")
      (id, VertexData(name, vType))
    }

    // Read edges from CSV
    val edgesDF = spark.read.option("header", "true").csv(edgesPath)
    val edgesRDD: RDD[Edge[EdgeData]] = edgesDF.rdd.map { row =>
      val src = row.getAs[String]("src").toLong
      val dst = row.getAs[String]("dst").toLong
      val weight = Option(row.getAs[String]("weight")).map(_.toDouble).getOrElse(1.0)
      val qty = Option(row.getAs[String]("quantity")).map(_.toInt).getOrElse(1)
      val rev = Option(row.getAs[String]("revenue")).map(_.toDouble).getOrElse(0.0)
      Edge(src, dst, EdgeData(weight, qty, rev))
    }

    // Construct Graph
    val defaultVertex = VertexData("Missing", "unknown")
    val graph = Graph(verticesRDD, edgesRDD, defaultVertex)
    graph.cache()

    val numVertices = graph.numVertices
    val numEdges = graph.numEdges
    println(s"Graph constructed successfully: $numVertices vertices, $numEdges edges.")

    // 1. PageRank
    println("Running PageRank (tolerance 0.001, resetProb 0.15) ...")
    val ranks = graph.pageRank(0.001, 0.15).vertices

    // Join ranks with vertex names & types
    val rankedVertices = graph.vertices.join(ranks).map { case (id, (vData, rank)) =>
      (id, vData.name, vData.vertexType, rank)
    }

    val rankedDF = rankedVertices.toDF("vertex_id", "name", "vertex_type", "pagerank")
      .orderBy(desc("pagerank"))

    val topRankedPath = s"$outDir/pagerank_results.csv"
    rankedDF.limit(100).coalesce(1).write.mode("overwrite").option("header", "true").csv(topRankedPath)
    println(s"Saved top PageRank results to $topRankedPath")

    // 2. Connected Components
    println("Computing Connected Components ...")
    val cc = graph.connectedComponents().vertices
    val numComponents = cc.map(_._2).distinct().count()
    println(s"Identified $numComponents connected components.")

    // 3. In-Degrees and Out-Degrees
    val inDegrees = graph.inDegrees.toDF("vertex_id", "in_degree")
    val outDegrees = graph.outDegrees.toDF("vertex_id", "out_degree")

    // Save summary metrics
    val metricsData = Seq(
      ("num_vertices", numVertices.toString),
      ("num_edges", numEdges.toString),
      ("num_connected_components", numComponents.toString),
      ("top_ranked_item", rankedDF.first().getAs[String]("name"))
    )
    val metricsDF = metricsData.toDF("metric", "value")
    val evalMetricsPath = s"$projectDir/output/evaluation/graphx_metrics.csv"
    metricsDF.coalesce(1).write.mode("overwrite").option("header", "true").csv(evalMetricsPath)

    println("=== GRAPHX ANALYSIS COMPLETE ===")
    rankedDF.show(15, truncate = false)

    spark.stop()
  }
}
