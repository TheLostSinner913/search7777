package com.maersk.domain;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@NoArgsConstructor
@Data
public class MaerskPriceDetails {
    @JsonProperty("containerType")
    private String containerType;
    @JsonProperty("status")
    private String status;
    @JsonProperty("msg")
    private Integer msg;
    @JsonProperty("priceInfo")
    private List<PriceInfo> priceInfo;
    @JsonProperty("maerskSpotFees")
    private List<MaerskSpotFees> maerskSpotFees;
    @JsonProperty("shipInfo")
    private ShipInfo shipInfo;
    @JsonProperty("importDemurrageContainerFees")
    private List<ImportDemurrageContainerFees> importDemurrageContainerFees;
    @JsonProperty("freePeriodDays")
    private List<FreePeriodDays> freePeriodDays;

    @NoArgsConstructor
    @Data
    public static class ShipInfo {
        @JsonProperty("vessel_name")
        private String vesselName;
        @JsonProperty("voyageNumber")
        private String voyageNumber;
        @JsonProperty("fromLocationDate")
        private String fromLocationDate;
        @JsonProperty("fromLocationSiteName")
        private String fromLocationSiteName;
        @JsonProperty("toLocation")
        private String toLocation;
        @JsonProperty("toLocationSiteName")
        private String toLocationSiteName;
        @JsonProperty("routeCode")
        private String routeCode;
        @JsonProperty("routeScheduleInfo")
        private List<RouteScheduleInfo> routeScheduleInfo;

        @NoArgsConstructor
        @Data
        public static class RouteScheduleInfo {
            @JsonProperty("mode")
            private String mode;
            @JsonProperty("vessel_name")
            private String vesselName;
            @JsonProperty("voyageNumber")
            private String voyageNumber;
            @JsonProperty("fromLocationDate")
            private String fromLocationDate;
            @JsonProperty("fromLocationSiteName")
            private String fromLocationSiteName;
            @JsonProperty("fromLocationUnLocCode")
            private String fromLocationUnLocCode;
            @JsonProperty("toLocation")
            private String toLocation;
            @JsonProperty("toLocationSiteName")
            private String toLocationSiteName;
            @JsonProperty("toLocationUnLocCode")
            private String toLocationUnLocCode;
        }
    }

    @NoArgsConstructor
    @Data
    public static class PriceInfo {
        @JsonProperty("item")
        private String item;
        @JsonProperty("price")
        private String price;
        @JsonProperty("currency")
        private String currency;
        @JsonProperty("unitPrice")
        private String unitPrice;
        @JsonProperty("qty")
        private String qty;
        @JsonProperty("measuringMethod")
        private String measuringMethod;
        @JsonProperty("amountusd")
        private String amountusd;
        @JsonProperty("ratetype")
        private String ratetype;
    }

    @NoArgsConstructor
    @Data
    public static class MaerskSpotFees {
        @JsonProperty("item")
        private String item;
        @JsonProperty("price")
        private Integer price;
        @JsonProperty("currency")
        private String currency;
        @JsonProperty("containerSizeType")
        private String containerSizeType;
    }

    @NoArgsConstructor
    @Data
    public static class ImportDemurrageContainerFees {
        @JsonProperty("freetimeStartEvent")
        private String freetimeStartEvent;
        @JsonProperty("periodValidity")
        private String periodValidity;
        @JsonProperty("chargePerDiem")
        private Integer chargePerDiem;
        @JsonProperty("currencyOfCharge")
        private String currencyOfCharge;
    }

    @NoArgsConstructor
    @Data
    public static class FreePeriodDays {
        @JsonProperty("days")
        private Integer days;
        @JsonProperty("amount")
        private Integer amount;
        @JsonProperty("currency")
        private String currency;
    }
}
