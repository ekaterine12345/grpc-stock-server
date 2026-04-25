package com.example.stock_trading_server.service;

import com.example.gprc.StockRequest;
import com.example.gprc.StockResponse;
import com.example.gprc.StockTradingServiceGrpc;
import com.example.stock_trading_server.entity.Stock;
import com.example.stock_trading_server.repository.StockRepository;
import io.grpc.stub.StreamObserver;
import org.springframework.grpc.server.service.GrpcService;

import java.time.Instant;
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
}
