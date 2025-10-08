

package com.example.claims_service.repository;

import org.springframework.data.mongodb.repository.MongoRepository;
import com.example.claims_service.model.Claim;
import org.springframework.stereotype.Repository;

@Repository
public interface PostRepository extends MongoRepository<Claim, String> {
    Claim findByBillId(Long billId);
}