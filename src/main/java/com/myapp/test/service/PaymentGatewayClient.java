package com.myapp.test.service;

import org.springframework.stereotype.Component;

@Component
public class PaymentGatewayClient {

	public String callExternalAPI(double amount) {
		return "string";
	}
}
