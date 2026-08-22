package com.park.utmstack.service.network_scan;

import com.park.utmstack.domain.UtmAssetMetrics;
import com.park.utmstack.domain.network_scan.AssetGroupFilter;
import com.park.utmstack.domain.network_scan.UtmAssetGroup;
import com.park.utmstack.domain.network_scan.UtmNetworkScan;
import com.park.utmstack.repository.UtmAssetMetricsRepository;
import com.park.utmstack.repository.network_scan.UtmAssetGroupRepository;
import com.park.utmstack.repository.network_scan.UtmNetworkScanRepository;
import com.park.utmstack.service.dto.network_scan.AssetGroupDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.InvalidDataAccessResourceUsageException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;

import javax.persistence.EntityManager;
import javax.persistence.Query;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Service Implementation for managing UtmAssetGroup.
 */
@Service
@Transactional
public class UtmAssetGroupService {

    private final Logger log = LoggerFactory.getLogger(UtmAssetGroupService.class);
    private static final String CLASSNAME = "UtmAssetGroupService";
    
    // Whitelist of allowed columns for sorting to prevent SQL injection
    private static final List<String> ALLOWED_SORT_COLUMNS = List.of(
        "id", "group_name", "groupName", "type", "created_date", "createdDate",
        "modified_date", "modifiedDate", "group_description", "groupDescription"
    );

    private final UtmAssetGroupRepository utmAssetGroupRepository;
    private final UtmAssetMetricsRepository assetMetricsRepository;
    private final UtmNetworkScanRepository networkScanRepository;
    private final EntityManager em;

    public UtmAssetGroupService(UtmAssetGroupRepository utmAssetGroupRepository,
                                UtmAssetMetricsRepository assetMetricsRepository,
                                UtmNetworkScanRepository networkScanRepository, EntityManager em) {
        this.utmAssetGroupRepository = utmAssetGroupRepository;
        this.assetMetricsRepository = assetMetricsRepository;
        this.networkScanRepository = networkScanRepository;
        this.em = em;
    }

    /**
     * Save a utmAssetGroup.
     *
     * @param utmAssetGroup the entity to save
     * @return the persisted entity
     */
    public UtmAssetGroup save(UtmAssetGroup utmAssetGroup) {
        log.debug("Request to save UtmAssetGroup : {}", utmAssetGroup);
        return utmAssetGroupRepository.save(utmAssetGroup);
    }

    /**
     * Get all the utmAssetGroups.
     *
     * @param pageable the pagination information
     * @return the list of entities
     */
    @Transactional(readOnly = true)
    public Page<UtmAssetGroup> findAll(Pageable pageable) {
        log.debug("Request to get all UtmAssetGroups");
        return utmAssetGroupRepository.findAll(pageable);
    }

    public Page<AssetGroupDTO> searchGroupsByFilter(AssetGroupFilter filter, Pageable pageable) throws Exception {
        final String ctx = CLASSNAME + ".searchGroupsByFilter";
        try {
            Map<String, Object> parameters = new HashMap<>();
            String query = searchQueryBuilder(filter, parameters);
            String queryWithPaginationAndSort = paginateAndSort(query, pageable);
            
            // Create count query with parameters
            Query countQuery = em.createNativeQuery(String.format("SELECT count(*) FROM (%1$s) AS total", query));
            setQueryParameters(countQuery, parameters);
            BigInteger count = (BigInteger) countQuery.getSingleResult();
            
            // Create result query with parameters
            Query resultQuery = em.createNativeQuery(queryWithPaginationAndSort, UtmAssetGroup.class);
            setQueryParameters(resultQuery, parameters);
            List<UtmAssetGroup> results = new ArrayList<>(resultQuery.getResultList());

            if (!CollectionUtils.isEmpty(results)) {
                results.forEach(g -> {
                    Optional<List<UtmNetworkScan>> assetsOpt = networkScanRepository.findAllByGroupId(g.getId());

                    if (assetsOpt.isPresent()) {
                        g.setAssets(assetsOpt.get());
                        List<String> collect = assetsOpt.get().stream().map(UtmNetworkScan::getAssetName).collect(Collectors.toList());
                        List<UtmAssetMetrics> metrics = assetMetricsRepository.findAllByAssetNameIn(collect);
                        g.setMetrics(metrics);
                    }
                });
            }
            return new PageImpl<>(results.stream().map(AssetGroupDTO::new).collect(Collectors.toList()), pageable, count.longValue());
        } catch (InvalidDataAccessResourceUsageException e) {
            String msg = ctx + ": " + e.getMostSpecificCause().getMessage().replaceAll("\n", "");
            throw new Exception(msg);
        } catch (Exception e) {
            throw new Exception(ctx + ": " + e.getMessage());
        }
    }


    /**
     * Get one utmAssetGroup by id.
     *
     * @param id the id of the entity
     * @return the entity
     */
    @Transactional(readOnly = true)
    public Optional<UtmAssetGroup> findOne(Long id) {
        log.debug("Request to get UtmAssetGroup : {}", id);
        return utmAssetGroupRepository.findById(id);
    }

    /**
     * Delete the utmAssetGroup by id.
     *
     * @param id the id of the entity
     */
    public void delete(Long id) {
        log.debug("Request to delete UtmAssetGroup : {}", id);
        utmAssetGroupRepository.deleteById(id);
    }
    
    /**
     * Helper method to set query parameters
     */
    private void setQueryParameters(Query query, Map<String, Object> parameters) {
        for (Map.Entry<String, Object> entry : parameters.entrySet()) {
            query.setParameter(entry.getKey(), entry.getValue());
        }
    }

    private String searchQueryBuilder(AssetGroupFilter filters, Map<String, Object> parameters) {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT DISTINCT utm_asset_group.* FROM utm_asset_group LEFT JOIN utm_network_scan ON utm_asset_group.id = utm_network_scan.group_id where type = :assetType \n");
        
        // Use parameterized query for assetType
        parameters.put("assetType", filters.getAssetType() != null ? filters.getAssetType() : "");

        if (Objects.isNull(filters))
            return sb.toString();

        boolean where = false;

        // id
        if (Objects.nonNull(filters.getId())) {
            sb.append("AND utm_asset_group.id = :groupId\n");
            parameters.put("groupId", filters.getId());
            where = false;
        }

        // groupName - use parameterized query with LIKE
        if (StringUtils.hasText(filters.getGroupName())) {
            sb.append(where ? "WHERE " : "AND ")
                .append("lower(utm_asset_group.group_name) LIKE :groupName\n");
            parameters.put("groupName", "%" + filters.getGroupName().toLowerCase() + "%");
            where = false;
        }

        // createdDate - use parameterized queries
        if (Objects.nonNull(filters.getInitDate()) && Objects.nonNull(filters.getEndDate())) {
            sb.append(where ? "WHERE " : "AND ")
                .append("(utm_asset_group.created_date BETWEEN :initDate AND :endDate)\n");
            parameters.put("initDate", filters.getInitDate());
            parameters.put("endDate", filters.getEndDate());
            where = false;
        }

        // assetType - use parameterized query with IN clause
        if (!CollectionUtils.isEmpty(filters.getType())) {
            sb.append(where ? "WHERE " : "AND ")
                .append("utm_network_scan.asset_type_id IN (SELECT utm_asset_types.id FROM utm_asset_types WHERE utm_asset_types.type_name IN (:typeNames))\n");
            parameters.put("typeNames", filters.getType());
            where = false;
        }

        // serverName - use parameterized query with IN clause
        if (!CollectionUtils.isEmpty(filters.getProbe())) {
            sb.append(where ? "WHERE " : "AND ")
                .append("utm_network_scan.server_name IN (:probeNames)\n");
            parameters.put("probeNames", filters.getProbe());
            where = false;
        }

        // assetOs - use parameterized query with IN clause
        if (!CollectionUtils.isEmpty(filters.getOs())) {
            sb.append(where ? "WHERE " : "AND ")
                .append("utm_network_scan.asset_os IN (:osNames)\n");
            parameters.put("osNames", filters.getOs());
            where = false;
        }

        // assetIp - use parameterized query with IN clause
        if (!CollectionUtils.isEmpty(filters.getAssetIp())) {
            sb.append(where ? "WHERE " : "AND ")
                .append("utm_network_scan.asset_ip IN (:assetIps)\n");
            parameters.put("assetIps", filters.getAssetIp());
            where = false;
        }

        // assetName - use parameterized query with IN clause
        if (!CollectionUtils.isEmpty(filters.getAssetName())) {
            sb.append(where ? "WHERE " : "AND ")
                .append("utm_network_scan.asset_name IN (:assetNames)\n");
            parameters.put("assetNames", filters.getAssetName());
        }

        return sb.toString();
    }

    private String paginateAndSort(String query, Pageable pageable) {
        final String ctx = CLASSNAME + ".paginateAndSort";
        StringBuilder sb = new StringBuilder(query);

        try {
            Sort sort = pageable.getSort();

            if (sort.isSorted()) {
                sb.append("ORDER BY ");
                boolean firstProperty = true;

                List<Sort.Order> orders = sort.stream().collect(Collectors.toList());

                for (Sort.Order order : orders) {
                    String property = order.getProperty();
                    
                    // Validate column name against whitelist to prevent SQL injection
                    if (!ALLOWED_SORT_COLUMNS.contains(property)) {
                        log.warn("Attempted to sort by non-whitelisted column: {}", property);
                        throw new IllegalArgumentException("Invalid sort column: " + property);
                    }
                    
                    // Convert camelCase to snake_case for database columns
                    String columnName = convertToSnakeCase(property);
                    
                    sb.append(String.format(firstProperty ? "%1$s %2$s" : ", %1$s %2$s", columnName, order.getDirection().name()));
                    firstProperty = false;
                }
            }

            if (pageable.isPaged())
                sb.append(String.format(" OFFSET %1$s LIMIT %2$s", pageable.getOffset(), pageable.getPageSize()));

            return sb.toString();
        } catch (Exception e) {
            throw new RuntimeException(ctx + ": " + e.getMessage());
        }
    }
    
    /**
     * Convert camelCase to snake_case for database column names
     */
    private String convertToSnakeCase(String camelCase) {
        // Handle common mappings
        switch (camelCase) {
            case "groupName":
                return "group_name";
            case "createdDate":
                return "created_date";
            case "modifiedDate":
                return "modified_date";
            case "groupDescription":
                return "group_description";
            default:
                // If already in snake_case or simple name, return as-is
                return camelCase;
        }
    }
}
