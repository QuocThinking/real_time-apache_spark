package salesAnalysis;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.java.tuple.Tuple6;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import salesAnalysis.dto.CategorySalesDTO;
import salesAnalysis.entities.OrderItem;
import salesAnalysis.entities.Product;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import java.util.HashMap;
import java.util.Map;

public class DataBatchJob {

    public static void main(String[] args) throws Exception {

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH); // Batch mode giống DataSet API cũ

        // -------- Đọc OrderItems CSV --------
        FileSource<String> orderItemsSource = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), new Path("/Users/phucanhtrannguyen/ApacheFlink-SalesAnalytics/Datasets/order_items.csv"))
                .build();

        DataStream<OrderItem> orderItems = env.fromSource(orderItemsSource, WatermarkStrategy.noWatermarks(), "OrderItemsSource")
                .filter(line -> !line.startsWith("OrderItemID")) // bỏ header
                .map(line -> {
                    String[] fields = line.split(",");
                    return new OrderItem(
                            Integer.parseInt(fields[0]),
                            Integer.parseInt(fields[1]),
                            Integer.parseInt(fields[2]),
                            Integer.parseInt(fields[3]),
                            Float.parseFloat(fields[4])
                    );
                });

        // -------- Đọc Products CSV --------
        FileSource<String> productsSource = FileSource
                .forRecordStreamFormat(new TextLineInputFormat(), new Path("/Users/phucanhtrannguyen/ApacheFlink-SalesAnalytics/Datasets/products.csv"))
                .build();

        DataStream<Product> products = env.fromSource(productsSource, WatermarkStrategy.noWatermarks(), "ProductsSource")
                .filter(line -> !line.startsWith("ProductID"))
                .map(line -> {
                    String[] fields = line.split(",");
                    return new Product(
                            Integer.getInteger(fields[0]),
                            fields[1],
                            fields[2],
                            Double.parseDouble(fields[3]),
                            fields[4]
                            );
                });

        // -------- Broadcast products --------
        Map<String, String> dummyMap = new HashMap<>();
        MapStateDescriptor<Integer, Product> productStateDescriptor =
                new MapStateDescriptor<>(
                        "productsBroadcastState",
                        Types.INT,      // key type
                        Types.POJO(Product.class) // value type
                );

        BroadcastStream<Product> broadcastProducts = products.broadcast(productStateDescriptor);

        // -------- Join orderItems với products --------
        DataStream<Tuple6<String, String, Float, Integer, Float, String>> joined = orderItems
                .connect(broadcastProducts)
                .process(new ProductBroadcastJoin());

        // -------- Group & Reduce theo category --------
        DataStream<CategorySalesDTO> categorySales = joined
                .map((MapFunction<Tuple6<String, String, Float, Integer, Float, String>, CategorySalesDTO>) record ->
                        new CategorySalesDTO(record.f5, record.f4, 1))
                .keyBy(CategorySalesDTO::getCategory)
                .reduce((ReduceFunction<CategorySalesDTO>) (v1, v2) ->
                        new CategorySalesDTO(
                                v1.category,
                                v1.totalSales + v2.totalSales,
                                v1.count + v2.count
                        )
                );

        // -------- Ghi ra CSV --------
        FileSink<String> sink = FileSink
                .forRowFormat(new Path("/Users/phucanhtrannguyen/ApacheFlink-SalesAnalytics/output/new-output.csv"), new SimpleStringEncoder<String>("UTF-8"))
                .build();

        categorySales
                .map(dto -> dto.category + "," + dto.totalSales + "," + dto.count)
                .sinkTo(sink);

        env.execute("Sales Analysis - Flink 2.1.0");
    }
}
