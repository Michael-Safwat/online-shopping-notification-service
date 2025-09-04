package com.michael.microservices.service;

import com.michael.microservices.order.event.OrderPlacedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.mail.MailException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.mail.javamail.MimeMessagePreparator;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationService {

    private final JavaMailSender javaMailSender;

    @KafkaListener(topics = "order-placed")
    public void listen(OrderPlacedEvent orderPlacedEvent){
        log.info("Got message from order-placed topic {}", orderPlacedEvent);

        MimeMessagePreparator mimeMessagePreparator = mimeMessage -> {
            MimeMessageHelper mimeMessageHelper = new MimeMessageHelper(mimeMessage);
            mimeMessageHelper.setFrom("springshop@email.com");
            mimeMessageHelper.setTo(orderPlacedEvent.getEmail().toString()); // Trim whitespace
            mimeMessageHelper.setSubject(String.format("Your order with OrderNumber %s is placed successfully", orderPlacedEvent.getOrderNumber()));
            mimeMessageHelper.setText(String.format("""
                            Hi
                            
                            Your order with order number %s is now placed successfully.
                            
                            Best regards,
                            Spring Shop
                            """,
                    orderPlacedEvent.getOrderNumber()));
        };

        try {
            javaMailSender.send(mimeMessagePreparator);
            log.info("Order Notification email sent successfully to: {}", orderPlacedEvent.getEmail());
        } catch (MailException e){
            log.error("Exception occurred when sending email to: {} - Error: {}",
                    orderPlacedEvent.getEmail(), e.getMessage(), e);
            // Don't throw runtime exception - this will cause Kafka consumer to retry indefinitely
            // Instead, you might want to implement a dead letter queue or retry mechanism
        } catch (Exception e) {
            log.error("Unexpected exception occurred when sending email: {}", e.getMessage(), e);
        }
    }
}
