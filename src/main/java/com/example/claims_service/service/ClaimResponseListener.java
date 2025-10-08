package com.example.claims_service.service;
//import com.example.claims_service.repository.BillRepository;
import com.example.claims_service.events.ClaimResponseEvent;
import com.example.claims_service.repository.PostRepository;
import org.springframework.stereotype.Service;

import com.example.claims_service.model.*;
//import com.example.HMS.billings.model.Bill;
import org.springframework.kafka.annotation.KafkaListener;


@Service
public class ClaimResponseListener {

    private final PostRepository claimRepository;


    public ClaimResponseListener(PostRepository claimRepository) {
        this.claimRepository = claimRepository;

    }
    //consumer
    @KafkaListener(topics = "claims.responses", groupId = "hospital")
    public void onClaimResponse(ClaimResponseEvent resp) {
        Claim claim = claimRepository.findById(resp.getClaimId()).orElse(null);
        if (claim == null) return;

        if (resp.getStatus().equals("APPROVED")) {
            claim.setClaimStatus(Claim.ClaimStatus.APPROVED);



        } else {
            claim.setClaimStatus(Claim.ClaimStatus.REJECTED);
        }

        claimRepository.save(claim);
    }
}
