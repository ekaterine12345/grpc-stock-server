package com.example.stock_trading_server.service;

import com.example.gprc.OrderSummary;
import com.example.gprc.StockOrder;
import com.example.gprc.StockRequest;
import com.example.gprc.StockResponse;
import com.example.gprc.StockTradingServiceGrpc;
import com.example.gprc.TradeStatus;
import com.example.stock_trading_server.entity.Stock;
import com.example.stock_trading_server.repository.StockRepository;
import io.grpc.stub.StreamObserver;
import org.springframework.grpc.server.service.GrpcService;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Random;
import java.util.concurrent.TimeUnit;

@GrpcService
public class StockTradingServiceImpl extends StockTradingServiceGrpc.StockTradingServiceImplBase {

    private final StockRepository stockRepository;

    public StockTradingServiceImpl(StockRepository stockRepository) {
        this.stockRepository = stockRepository;
    }


    @Override
    public void getStockPrice(StockRequest request, StreamObserver<StockResponse> responseObserver) {
        String symbolName = request.getStockSymbol();
        Stock stock = stockRepository.findByStockSymbol(symbolName);

        StockResponse stockResponse = StockResponse.newBuilder()
                .setStockSymbol(stock.getStockSymbol())
                .setPrice(stock.getPrice())
                .setTimestamp(stock.getLastUpdated().toString())
                .build();

        responseObserver.onNext(stockResponse);
        responseObserver.onCompleted();
    }

    @Override
    public void subscribeStockPrice(StockRequest request, StreamObserver<StockResponse> responseObserver) {
       String sybmolName = request.getStockSymbol();

       try{
            for(int i=0; i<10; i++){
                StockResponse stockResponse = StockResponse.newBuilder()
                        .setStockSymbol(sybmolName)
                        .setPrice(new Random().nextDouble(300))
                        .setTimestamp(Instant.now().toString())
                        .build();
                responseObserver.onNext(stockResponse);
                TimeUnit.SECONDS.sleep(1);
            }
            responseObserver.onCompleted();
       }
       catch (Exception ex){
           responseObserver.onError(ex);
       }
    }

    @Override
    public StreamObserver<StockOrder> bulkStockOrder(StreamObserver<OrderSummary> responseObserver) {

        return new StreamObserver<StockOrder>() {

            private int totalOrders = 0;
            private double totalAmount = 0;
            private int successCount = 0;

            @Override
            public void onNext(StockOrder stockOrder) {
                totalOrders++;
                totalAmount += stockOrder.getPrice() * stockOrder.getQuantity();
                successCount++;
                System.out.println("Received order : " + stockOrder);
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println("Server unable to process the request : "
                        +throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                OrderSummary summary = OrderSummary.newBuilder()
                        .setTotalOrders(totalOrders)
                        .setSuccessCount(successCount)
                        .setTotalAmount(totalAmount)
                        .build();

                responseObserver.onNext(summary);
                responseObserver.onCompleted();

            }
        };
    }

    @Override
    public StreamObserver<StockOrder> liveTrading(StreamObserver<TradeStatus> responseObserver) {
        return new StreamObserver<StockOrder>() {
            @Override
            public void onNext(StockOrder stockOrder) {
                System.out.println("Received order: " + stockOrder);

                String status = "EXECUTED";
                String message = "Order processed successfully";

                if (stockOrder.getQuantity() <= 0) {
                    status = "FAILED";
                    message = "Invalid quantity";
                }

                TradeStatus response = TradeStatus.newBuilder()
                        .setOrderId(stockOrder.getOrderId())
                        .setStatus(status)
                        .setMessage(message)
                        .setTimestamp(LocalDateTime.now().format(DateTimeFormatter.ISO_DATE_TIME))
                        .build();


                responseObserver.onNext(response);

            }

            @Override
            public void onError(Throwable throwable) {
                System.err.println("Error " + throwable.getMessage());
            }

            @Override
            public void onCompleted() {
                responseObserver.onCompleted();
            }
        };
    }
}
