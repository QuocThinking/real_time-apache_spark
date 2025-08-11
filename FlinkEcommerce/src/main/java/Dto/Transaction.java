package Dto;

import lombok.Data;

import java.sql.Timestamp;

@Data
public class Transaction {

/*
* "transactionId": "a2b5db53-68fb-43f2-aae2-8f15f850e3b8", "productId": "product5",
* "productName": "headphone",
* "productCategory": "home",
* "productPrice": 16.47,
* "productQuantity": 3,
* "productBrand": "mi", "currency": "USD", "customerId": "kimberly65",
* "transactionDate": "2025-08-01T08:56:04.123460",
* "paymentMethod": "debit_card", "totalAmount": 49.41
* */


    private String transactionId;
    private String productId;
    private String productName;
    private String productCategory;
    private double productPrice;
    private int productQuantity;
    private String productBrand;
    private double totalAmount;
    private String currency;
    private String customerId;
    private Timestamp transactionDate;
    private String paymentMethod;

}
